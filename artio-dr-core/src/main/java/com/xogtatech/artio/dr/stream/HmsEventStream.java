/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.stream;

import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.daemon.ActiveComponent;
import com.xogtatech.artio.dr.state.StateStore;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.conf.HiveConf;
import org.apache.hadoop.hive.metastore.HiveMetaStoreClient;
import org.apache.hadoop.hive.metastore.IMetaStoreClient;
import org.apache.hadoop.hive.metastore.api.CurrentNotificationEventId;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.NotificationEventResponse;
import org.apache.hadoop.hive.metastore.messaging.EventMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Hive Metastore Notification Log poller.
 *
 * <p>Polls {@code IMetaStoreClient.getNextNotification(lastEventId, maxEvents, null)}
 * on a fixed interval (default 1 second) and emits normalized {@link HmsEvent}
 * instances to the supplied consumer.
 *
 * <p>The HMS Notification Log is the canonical CDC mechanism for HMS. It is a
 * stable Thrift API that survives HMS upgrades — unlike Debezium on the backing
 * database, which depends on HMS's internal schema. This is why we never touch the
 * HMS database directly.
 *
 * <p>Watermarks: the {@code lastHmsEventId} is advanced at the end of every non-empty
 * poll batch, guaranteeing at-least-once processing on daemon restart or failover.
 * Downstream components must be idempotent — they already are, since HMS replay uses
 * {@code createOrAlter} semantics and file operations use {@code FileSystem.create}
 * with overwrite.
 *
 * <p>Retention requirement: {@code hive.metastore.event.db.listener.ttr} on the HMS
 * backend must be set to a value substantially longer than any expected daemon
 * outage — the pre-deployment checklist in the design doc recommends ≥ 72 hours.
 */
public final class HmsEventStream implements ActiveComponent {

    private static final Logger log = LoggerFactory.getLogger(HmsEventStream.class);
    private static final long   DEFAULT_POLL_INTERVAL_MS = 1000L;
    private static final int    DEFAULT_BATCH_SIZE = 1000;

    private final String hmsThriftUri;
    private final StateStore stateStore;
    private final Consumer<HmsEvent> sink;
    private final long pollIntervalMs;

    private final AtomicBoolean running = new AtomicBoolean(false);

    /** Set when a notification-log gap is detected; HMS replication halts. */
    private final AtomicBoolean gapDetected = new AtomicBoolean(false);

    /** True if a notification gap halted HMS replication (needs operator bootstrap). */
    public boolean isGapDetected() { return gapDetected.get(); }
    private Thread worker;
    private IMetaStoreClient client;

    public HmsEventStream(String hmsThriftUri,
                          StateStore stateStore,
                          Consumer<HmsEvent> sink) {
        this(hmsThriftUri, stateStore, sink, DEFAULT_POLL_INTERVAL_MS);
    }

    public HmsEventStream(String hmsThriftUri,
                          StateStore stateStore,
                          Consumer<HmsEvent> sink,
                          long pollIntervalMs) {
        this.hmsThriftUri   = Objects.requireNonNull(hmsThriftUri);
        this.stateStore     = Objects.requireNonNull(stateStore);
        this.sink           = Objects.requireNonNull(sink);
        this.pollIntervalMs = pollIntervalMs;
    }

    @Override
    public String name() { return "HmsEventStream"; }

    @Override
    public void start() throws Exception {
        if (!running.compareAndSet(false, true)) return;

        // The metastore connection is established on the worker thread, not
        // here. An HMS that is briefly down — restarting, or simply slower to
        // come up than the daemon — must not abort daemon startup: HDFS
        // replication is independent of HMS and has to keep running. The
        // worker retries until HMS answers.
        worker = new Thread(this::run, "artio-dr-hms-stream");
        worker.setDaemon(true);
        worker.start();
        log.info("HmsEventStream started against {}", hmsThriftUri);
    }

    /**
     * Connect to HMS, retrying until successful or the component is stopped.
     *
     * @return true once connected; false if the stream was stopped while waiting
     */
    private boolean connectWithRetry() {
        long backoffMs = pollIntervalMs;
        int  attempt   = 0;
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                HiveConf conf = new HiveConf(new Configuration(), HmsEventStream.class);
                conf.setVar(HiveConf.ConfVars.METASTOREURIS, hmsThriftUri);
                client = new HiveMetaStoreClient(conf);
                if (attempt > 0) {
                    log.info("Connected to HMS at {} after {} failed attempts", hmsThriftUri, attempt);
                }
                return true;
            } catch (Exception e) {
                attempt++;
                log.warn("Cannot reach HMS at {} (attempt {}) — HDFS replication continues; " +
                         "metadata replication starts once HMS answers. Cause: {}",
                         hmsThriftUri, attempt, e.toString());
                sleepQuietly(backoffMs);
                backoffMs = Math.min(backoffMs * 2, 30_000L);
            }
        }
        return false;
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) return;
        if (worker != null) {
            worker.interrupt();
            try { worker.join(TimeUnit.SECONDS.toMillis(10)); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        if (client != null) {
            try { client.close(); } catch (RuntimeException ignore) {}
        }
        log.info("HmsEventStream stopped");
    }

    // ── Worker loop ────────────────────────────────────────────────────────

    private void run() {
        if (!connectWithRetry()) return;   // stopped before HMS became reachable

        long resumeEventId;
        try {
            Watermarks w = stateStore.readWatermarks();
            resumeEventId = w.isInitialized() ? w.getLastHmsEventId() : resolveCurrentHmsId();
            log.info("HMS notification stream resuming at eventId={}", resumeEventId);
        } catch (Exception e) {
            log.error("Failed to determine HMS resume position — aborting", e);
            return;
        }

        long lastProcessedId = resumeEventId;

        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                NotificationEventResponse resp =
                        client.getNextNotification(lastProcessedId, DEFAULT_BATCH_SIZE, null);

                List<NotificationEvent> events = resp == null ? null : resp.getEvents();
                if (events == null || events.isEmpty()) {
                    sleepQuietly(pollIntervalMs);
                    continue;
                }

                // GAP DETECTION. HMS notification log rows are purged after
                // hive.metastore.event.db.listener.timetolive (default 86400s
                // = ONE DAY). If the daemon was down longer, the first event
                // returned is later than watermark+1 and the missing events
                // are unrecoverable from the log. Silent continuation would
                // mean silent metadata divergence — so we halt HMS replication
                // and demand an operator-initiated bootstrap instead.
                long firstReturned = events.get(0).getEventId();
                if (firstReturned > lastProcessedId + 1) {
                    log.error("HMS NOTIFICATION GAP: watermark={} but oldest available event={}. " +
                              "{} events were purged from the metastore notification log " +
                              "(hive.metastore.event.db.listener.timetolive exceeded during outage). " +
                              "HMS replication is HALTED to prevent silent divergence. " +
                              "Recovery: run an HMS bootstrap (full metastore re-sync), then " +
                              "reset the HMS watermark to the current notification id.",
                              lastProcessedId, firstReturned, firstReturned - lastProcessedId - 1);
                    gapDetected.set(true);
                    return;   // exit the poll loop; daemon health surfaces via metrics
                }

                for (NotificationEvent ne : events) {
                    HmsEvent translated = translate(ne);
                    try {
                        sink.accept(translated);
                    } catch (RuntimeException sinkEx) {
                        // Do NOT advance past a rejected event — that would
                        // permanently skip it. Back off and re-poll from the
                        // current watermark; getNextNotification re-serves it.
                        log.error("Sink rejected HMS event {} — will retry from eventId={}",
                                  translated, lastProcessedId, sinkEx);
                        checkpoint(lastProcessedId);
                        sleepQuietly(Math.min(pollIntervalMs * 5, 30_000L));
                        throw sinkEx;   // to outer catch → backoff → re-poll
                    }
                    lastProcessedId = ne.getEventId();
                }

                checkpoint(lastProcessedId);

            } catch (Exception e) {
                if (running.get()) {
                    log.warn("HMS notification poll failed — retrying after backoff", e);
                    sleepQuietly(Math.min(pollIntervalMs * 5, 30_000L));
                } else {
                    return;
                }
            }
        }
    }

    private long resolveCurrentHmsId() throws Exception {
        CurrentNotificationEventId current = client.getCurrentNotificationEventId();
        return current.getEventId();
    }

    // ── Translation ────────────────────────────────────────────────────────

    private HmsEvent translate(NotificationEvent ne) {
        HmsEvent.Type type = parseType(ne.getEventType());
        String partitionSpec = extractPartitionSpec(ne);
        return new HmsEvent(
                ne.getEventId(),
                type,
                ne.getDbName(),
                ne.getTableName(),
                partitionSpec,
                ne.getMessage(),
                Instant.ofEpochSecond(ne.getEventTime()));
    }

    private HmsEvent.Type parseType(String rawType) {
        if (rawType == null) return HmsEvent.Type.OTHER;
        // Map against the EventMessage constants to insulate against version drift
        if (EventMessage.EventType.CREATE_DATABASE.toString().equals(rawType)) return HmsEvent.Type.CREATE_DATABASE;
        if (EventMessage.EventType.DROP_DATABASE.toString().equals(rawType))   return HmsEvent.Type.DROP_DATABASE;
        if (EventMessage.EventType.CREATE_TABLE.toString().equals(rawType))    return HmsEvent.Type.CREATE_TABLE;
        if (EventMessage.EventType.ALTER_TABLE.toString().equals(rawType))     return HmsEvent.Type.ALTER_TABLE;
        if (EventMessage.EventType.DROP_TABLE.toString().equals(rawType))      return HmsEvent.Type.DROP_TABLE;
        if (EventMessage.EventType.ADD_PARTITION.toString().equals(rawType))   return HmsEvent.Type.ADD_PARTITION;
        if (EventMessage.EventType.ALTER_PARTITION.toString().equals(rawType)) return HmsEvent.Type.ALTER_PARTITION;
        if (EventMessage.EventType.DROP_PARTITION.toString().equals(rawType))  return HmsEvent.Type.DROP_PARTITION;
        if (EventMessage.EventType.INSERT.toString().equals(rawType))          return HmsEvent.Type.INSERT;
        return HmsEvent.Type.OTHER;
    }

    /**
     * Best-effort partition spec extraction. The full partition spec lives in the
     * JSON message body; we extract it here for the correlation key.
     * Returns null for table-level events. Failure to parse returns null — correlator
     * falls back to table-level matching.
     */
    private String extractPartitionSpec(NotificationEvent ne) {
        // Partition-level messages include partition values; table-level do not.
        // The exact parsing depends on HMS version — deferred to Drop 6 when full
        // PathRewriter parses the message body. For now, return null and let the
        // correlator use table-level matching.
        return null;
    }

    private void checkpoint(long eventId) {
        try {
            stateStore.advanceHmsEventId(eventId);
            log.debug("HMS watermark advanced to eventId={}", eventId);
        } catch (Exception e) {
            log.warn("HMS checkpoint failed at eventId={}", eventId, e);
        }
    }

    private static void sleepQuietly(long ms) {
        try { Thread.sleep(ms); }
        catch (InterruptedException e) { Thread.currentThread().interrupt(); }
    }
}
