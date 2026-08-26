/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.source;

import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.BlockLocation;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hdfs.DFSInotifyEventInputStream;
import org.apache.hadoop.hdfs.client.HdfsAdmin;
import org.apache.hadoop.hdfs.inotify.Event;
import org.apache.hadoop.hdfs.inotify.EventBatch;
import org.apache.hadoop.hdfs.inotify.MissingEventsException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Inotify-based {@link EventSource}. Fallback implementation for clusters without
 * QJM high availability (development clusters, single-NameNode test clusters).
 *
 * <p>For production deployments on QJM-HA clusters, prefer
 * {@code EditLogEventSource} — it has a significantly higher throughput ceiling
 * and does not add RPC load to the NameNode.
 *
 * <p>See {@link EventSource} for the shared contract.
 */
public final class InotifyEventSource implements EventSource {

    private static final Logger log = LoggerFactory.getLogger(InotifyEventSource.class);
    private static final long POLL_TIMEOUT_MS = 1000L;

    private final URI                 primaryNameNodeUri;
    private final StateStore          stateStore;
    private final Consumer<HdfsEvent> sink;
    private final int                 checkpointIntervalEvents;
    private final long                checkpointIntervalMs;
    private final CatchUpTrigger      catchUpTrigger;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean healthy = new AtomicBoolean(false);
    private Thread       worker;
    private FileSystem   fileSystem;
    private HdfsAdmin    admin;

    public InotifyEventSource(URI primaryNameNodeUri,
                              StateStore stateStore,
                              Consumer<HdfsEvent> sink,
                              int checkpointIntervalEvents,
                              long checkpointIntervalMs,
                              CatchUpTrigger catchUpTrigger) {
        this.primaryNameNodeUri       = Objects.requireNonNull(primaryNameNodeUri);
        this.stateStore               = Objects.requireNonNull(stateStore);
        this.sink                     = Objects.requireNonNull(sink);
        this.checkpointIntervalEvents = checkpointIntervalEvents;
        this.checkpointIntervalMs     = checkpointIntervalMs;
        this.catchUpTrigger           = Objects.requireNonNull(catchUpTrigger);
    }

    @Override public Kind   kind()      { return Kind.INOTIFY; }
    @Override public String name()      { return "InotifyEventSource"; }
    @Override public boolean isHealthy(){ return healthy.get(); }

    @Override
    public void start() throws Exception {
        if (!running.compareAndSet(false, true)) return;

        Configuration conf = new Configuration();
        fileSystem = FileSystem.get(primaryNameNodeUri, conf);
        admin      = new HdfsAdmin(primaryNameNodeUri, conf);

        worker = new Thread(this::run, "artio-dr-inotify");
        worker.setDaemon(true);
        worker.start();
        log.info("InotifyEventSource started against {}", primaryNameNodeUri);
    }

    @Override
    public void stop() throws Exception {
        if (!running.compareAndSet(true, false)) return;
        healthy.set(false);
        if (worker != null) {
            worker.interrupt();
            worker.join(TimeUnit.SECONDS.toMillis(10));
        }
        if (fileSystem != null) {
            try { fileSystem.close(); } catch (IOException ignore) {}
        }
        log.info("InotifyEventSource stopped");
    }

    // ── Worker ─────────────────────────────────────────────────────────────

    private void run() {
        long resumeTxId;
        try {
            Watermarks w = stateStore.readWatermarks();
            resumeTxId = w.isInitialized() ? w.getLastHdfsTxId() : 0L;
        } catch (Exception e) {
            log.error("Failed to read watermarks — aborting", e);
            return;
        }

        DFSInotifyEventInputStream stream;
        try {
            stream = (resumeTxId > 0)
                    ? admin.getInotifyEventStream(resumeTxId)
                    : admin.getInotifyEventStream();
            log.info("Inotify stream opened at txId={}", resumeTxId);
            healthy.set(true);
        } catch (IOException e) {
            log.error("Failed to open Inotify stream", e);
            return;
        }

        int  eventsSinceCheckpoint = 0;
        long lastCheckpointMs      = System.currentTimeMillis();
        long lastTxId              = resumeTxId;
        // Last txId whose events were ALL accepted by the sink. Checkpoints
        // only ever advance to this value — a rejected event pins the
        // watermark so the batch is re-served after restart/failover.
        long lastAckedTxId         = resumeTxId;

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                EventBatch batch = stream.poll(POLL_TIMEOUT_MS, TimeUnit.MILLISECONDS);
                if (batch == null) {
                    if (shouldCheckpointOnTime(lastCheckpointMs)) {
                        checkpoint(lastAckedTxId);
                        lastCheckpointMs = System.currentTimeMillis();
                        eventsSinceCheckpoint = 0;
                    }
                    continue;
                }
                lastTxId = batch.getTxid();
                for (Event raw : batch.getEvents()) {
                    HdfsEvent translated = translate(raw, lastTxId);
                    if (translated == null) continue;
                    try { sink.accept(translated); }
                    catch (RuntimeException sinkEx) {
                        // Do NOT advance past a rejected event — that would
                        // permanently skip it (the file would never replicate
                        // until a full reseed). Same contract as HmsEventStream:
                        // checkpoint the last ACKED txId, back off, and re-poll;
                        // getInotifyEventStream re-serves from the checkpoint.
                        log.error("Sink rejected {} — will retry from txId={}",
                                  translated, lastAckedTxId, sinkEx);
                        checkpoint(lastAckedTxId);
                        healthy.set(false);
                        sleepQuietly(Math.min(POLL_TIMEOUT_MS * 5, 30_000L));
                        healthy.set(true);
                        return;   // exit worker; failover/restart re-opens the stream
                    }
                    lastAckedTxId = lastTxId;
                    eventsSinceCheckpoint++;
                }
                if (eventsSinceCheckpoint >= checkpointIntervalEvents
                    || shouldCheckpointOnTime(lastCheckpointMs)) {
                    checkpoint(lastAckedTxId);
                    eventsSinceCheckpoint = 0;
                    lastCheckpointMs = System.currentTimeMillis();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (MissingEventsException e) {
                log.error("Edit log rolled past watermark — catch-up required", e);
                healthy.set(false);
                try { catchUpTrigger.trigger(lastTxId, -1); }
                catch (RuntimeException lex) { log.error("CatchUpTrigger threw", lex); }
                return;
            } catch (IOException e) {
                if (running.get()) {
                    log.warn("Inotify poll failed — backoff", e);
                    sleepQuietly(1000);
                } else return;
            }
        }
        if (lastAckedTxId > resumeTxId) checkpoint(lastAckedTxId);
    }

    private HdfsEvent translate(Event raw, long txId) {
        Instant now = Instant.now();
        switch (raw.getEventType()) {
            case CREATE: {
                Event.CreateEvent e = (Event.CreateEvent) raw;
                return new HdfsEvent(txId, HdfsEvent.Type.CREATE, e.getPath(),
                        null, -1, List.of(), now);
            }
            case CLOSE: {
                Event.CloseEvent e = (Event.CloseEvent) raw;
                return new HdfsEvent(txId, HdfsEvent.Type.CLOSE, e.getPath(),
                        null, e.getFileSize(), resolveBlockHosts(e.getPath()), now);
            }
            case APPEND: {
                Event.AppendEvent e = (Event.AppendEvent) raw;
                return new HdfsEvent(txId, HdfsEvent.Type.APPEND, e.getPath(),
                        null, -1, List.of(), now);
            }
            case RENAME: {
                Event.RenameEvent e = (Event.RenameEvent) raw;
                return new HdfsEvent(txId, HdfsEvent.Type.RENAME, e.getSrcPath(),
                        e.getDstPath(), -1, List.of(), now);
            }
            case UNLINK: {
                Event.UnlinkEvent e = (Event.UnlinkEvent) raw;
                return new HdfsEvent(txId, HdfsEvent.Type.UNLINK, e.getPath(),
                        null, -1, List.of(), now);
            }
            case METADATA: {
                Event.MetadataUpdateEvent e = (Event.MetadataUpdateEvent) raw;
                // Only attribute kinds we replicate produce a task; TIMES-only
                // updates flood the stream on busy clusters, so we still emit
                // (the translator maps to a cheap SET_ATTRS) but downstream
                // dedup within the delay window collapses repeats per path.
                return new HdfsEvent(txId, HdfsEvent.Type.METADATA, e.getPath(),
                        null, -1, List.of(), now);
            }
            case TRUNCATE: {
                Event.TruncateEvent e = (Event.TruncateEvent) raw;
                return new HdfsEvent(txId, HdfsEvent.Type.TRUNCATE, e.getPath(),
                        null, e.getFileSize(), List.of(), now);
            }
            default:
                return new HdfsEvent(txId, HdfsEvent.Type.UNKNOWN, null,
                        null, -1, List.of(), now);
        }
    }

    private List<String> resolveBlockHosts(String path) {
        try {
            BlockLocation[] locs = fileSystem.getFileBlockLocations(new Path(path), 0L, Long.MAX_VALUE);
            if (locs == null || locs.length == 0) return List.of();
            List<String> hosts = new ArrayList<>();
            for (BlockLocation bl : locs) {
                String[] h = bl.getHosts();
                if (h == null) continue;
                for (String host : h) if (!hosts.contains(host)) hosts.add(host);
            }
            return hosts;
        } catch (IOException e) {
            log.debug("Block-host lookup failed for {} — emitting empty", path);
            return List.of();
        }
    }

    private boolean shouldCheckpointOnTime(long lastCheckpointMs) {
        return System.currentTimeMillis() - lastCheckpointMs >= checkpointIntervalMs;
    }

    private void checkpoint(long txId) {
        try {
            stateStore.advanceHdfsTxId(txId);
        } catch (Exception e) {
            log.warn("Checkpoint failed at txId={}", txId, e);
        }
    }

    private static void sleepQuietly(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
