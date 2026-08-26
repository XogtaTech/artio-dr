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
 * QJM-direct {@link EventSource}. Reads HDFS edit log segments directly from
 * JournalNodes — no NameNode RPC load, much higher throughput ceiling than
 * Inotify, stable minimal field set that has not changed across Hadoop
 * versions.
 *
 * <p><b>Field set</b> (all effectively frozen since Hadoop 0.x):
 * <ul>
 *     <li>{@code txId}       — long
 *     <li>{@code opcode}     — byte (see {@link EditLogOp})
 *     <li>{@code path}       — string
 *     <li>{@code dstPath}    — string (RENAME only)
 *     <li>{@code fileSize}   — long (CLOSE only)
 *     <li>{@code mtime}      — long
 * </ul>
 *
 * <p><b>Operation</b>:
 * <ol>
 *     <li>On start, read {@code lastHdfsTxId} watermark from state store
 *     <li>Connect to configured JournalNodes, identify the finalized segment
 *         whose range contains {@code lastHdfsTxId + 1}, or the in-progress
 *         segment if the watermark is at the tail
 *     <li>Stream edit log records in protobuf format, translating recognized
 *         opcodes to {@link HdfsEvent} and skipping unrecognized ones
 *     <li>On segment roll (edits_inprogress_N becomes edits_M_N), transparently
 *         move to the next segment
 *     <li>On JournalNode failure, failover to the next configured JN
 *     <li>Checkpoint watermark at the configured interval
 * </ol>
 *
 * <p><b>Implementation note</b>: the actual wire-level QJournalProtocol
 * interaction is delegated to {@link JournalNodeReader}, which is implemented
 * using the public Hadoop {@code QuorumJournalManager} client. This file
 * intentionally keeps the daemon-level lifecycle and translation logic separate
 * from the wire protocol handling so the two concerns can evolve independently.
 *
 * <p><b>Scope note for Drop 2</b>: this class establishes the structure and
 * contract. The low-level JournalNode reader ({@link JournalNodeReader}) is
 * provided as an interface with a placeholder implementation that documents
 * the wire-level behaviour; wiring it to the real QJM client is deferred to
 * Drop 2b to keep Drop 2's surface area reviewable.
 */
public final class EditLogEventSource implements EventSource {

    private static final Logger log = LoggerFactory.getLogger(EditLogEventSource.class);

    private final List<URI>           journalNodes;
    private final URI                 primaryNameNodeUri;      // for block-host lookups only
    private final String              nameServiceId;           // logical nameservice, e.g. "ha-cluster"
    private final StateStore          stateStore;
    private final Consumer<HdfsEvent> sink;
    private final int                 checkpointIntervalEvents;
    private final long                checkpointIntervalMs;
    private final CatchUpTrigger      catchUpTrigger;
    private final JournalNodeReader.Factory readerFactory;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean healthy = new AtomicBoolean(false);
    private Thread worker;
    private FileSystem fileSystem;
    private JournalNodeReader reader;

    public EditLogEventSource(List<URI>           journalNodes,
                              URI                 primaryNameNodeUri,
                              String              nameServiceId,
                              StateStore          stateStore,
                              Consumer<HdfsEvent> sink,
                              int                 checkpointIntervalEvents,
                              long                checkpointIntervalMs,
                              CatchUpTrigger      catchUpTrigger,
                              JournalNodeReader.Factory readerFactory) {
        if (journalNodes == null || journalNodes.isEmpty()) {
            throw new IllegalArgumentException("At least one JournalNode URI required");
        }
        this.journalNodes             = List.copyOf(journalNodes);
        this.primaryNameNodeUri       = Objects.requireNonNull(primaryNameNodeUri);
        this.nameServiceId            = Objects.requireNonNull(nameServiceId);
        this.stateStore               = Objects.requireNonNull(stateStore);
        this.sink                     = Objects.requireNonNull(sink);
        this.checkpointIntervalEvents = checkpointIntervalEvents;
        this.checkpointIntervalMs     = checkpointIntervalMs;
        this.catchUpTrigger           = Objects.requireNonNull(catchUpTrigger);
        this.readerFactory            = Objects.requireNonNull(readerFactory);
    }

    @Override public Kind    kind()      { return Kind.EDIT_LOG; }
    @Override public String  name()      { return "EditLogEventSource"; }
    @Override public boolean isHealthy() { return healthy.get(); }

    @Override
    public void start() throws Exception {
        if (!running.compareAndSet(false, true)) return;

        Configuration conf = new Configuration();
        fileSystem = FileSystem.get(primaryNameNodeUri, conf);
        reader     = readerFactory.create(journalNodes, nameServiceId, conf);

        worker = new Thread(this::run, "artio-dr-editlog");
        worker.setDaemon(true);
        worker.start();
        log.info("EditLogEventSource started (journalNodes={}, nameservice={})",
                 journalNodes, nameServiceId);
    }

    @Override
    public void stop() throws Exception {
        if (!running.compareAndSet(true, false)) return;
        healthy.set(false);
        if (worker != null) {
            worker.interrupt();
            worker.join(TimeUnit.SECONDS.toMillis(10));
        }
        if (reader != null)     { try { reader.close();     } catch (Exception ignore) {} }
        if (fileSystem != null) { try { fileSystem.close(); } catch (IOException ignore) {} }
        log.info("EditLogEventSource stopped");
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

        try {
            reader.open(resumeTxId + 1);
            healthy.set(true);
            log.info("JournalNode reader opened at txId={}", resumeTxId + 1);
        } catch (JournalNodeReader.TxIdOutOfRetentionException e) {
            log.error("txId {} is older than JournalNode retention — catch-up required",
                      resumeTxId, e);
            healthy.set(false);
            catchUpTrigger.trigger(resumeTxId, e.currentMinTxId);
            return;
        } catch (Exception e) {
            log.error("Failed to open JournalNode reader", e);
            return;
        }

        int  eventsSinceCheckpoint = 0;
        long lastCheckpointMs      = System.currentTimeMillis();
        long lastTxId              = resumeTxId;

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                JournalNodeReader.EditRecord record = reader.nextRecord(1000);
                if (record == null) {
                    if (shouldCheckpointOnTime(lastCheckpointMs)) {
                        checkpoint(lastTxId);
                        lastCheckpointMs = System.currentTimeMillis();
                        eventsSinceCheckpoint = 0;
                    }
                    continue;
                }

                HdfsEvent translated = translate(record);
                lastTxId = record.txId;
                if (translated != null) {
                    try { sink.accept(translated); }
                    catch (RuntimeException sinkEx) {
                        log.error("Sink rejected {} — continuing", translated, sinkEx);
                    }
                    eventsSinceCheckpoint++;
                }

                if (eventsSinceCheckpoint >= checkpointIntervalEvents
                    || shouldCheckpointOnTime(lastCheckpointMs)) {
                    checkpoint(lastTxId);
                    eventsSinceCheckpoint = 0;
                    lastCheckpointMs = System.currentTimeMillis();
                }

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (JournalNodeReader.TxIdOutOfRetentionException e) {
                log.error("Edit log retention exceeded — catch-up required", e);
                healthy.set(false);
                catchUpTrigger.trigger(lastTxId, e.currentMinTxId);
                return;
            } catch (IOException e) {
                if (running.get()) {
                    log.warn("JournalNode read failed — backoff and retry", e);
                    healthy.set(false);
                    sleepQuietly(2000);
                    try { reader.reconnect(); healthy.set(true); }
                    catch (Exception rex) { log.error("Reconnect failed", rex); }
                } else return;
            }
        }
        if (lastTxId > resumeTxId) checkpoint(lastTxId);
    }

    // ── Translation ────────────────────────────────────────────────────────

    private HdfsEvent translate(JournalNodeReader.EditRecord record) {
        EditLogOp op = EditLogOp.fromCode(record.opcode);
        if (op == null) return null;   // unknown opcode — forward-compatible skip

        Instant ts = Instant.ofEpochMilli(record.mtimeMs > 0
                                          ? record.mtimeMs
                                          : System.currentTimeMillis());

        HdfsEvent.Type type = op.eventType;
        List<String> blockHosts = (type == HdfsEvent.Type.CLOSE)
                ? resolveBlockHosts(record.path)
                : List.of();

        return new HdfsEvent(
                record.txId,
                type,
                record.path,
                record.dstPath,
                record.fileSize,
                blockHosts,
                ts);
    }

    private List<String> resolveBlockHosts(String path) {
        if (path == null) return List.of();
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

    // ── Helpers ────────────────────────────────────────────────────────────

    private boolean shouldCheckpointOnTime(long lastCheckpointMs) {
        return System.currentTimeMillis() - lastCheckpointMs >= checkpointIntervalMs;
    }

    private void checkpoint(long txId) {
        try {
            Watermarks w = stateStore.readWatermarks();
            stateStore.writeWatermarks(w.withHdfsTxId(txId));
        } catch (Exception e) {
            log.warn("Checkpoint failed at txId={}", txId, e);
        }
    }

    private static void sleepQuietly(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
