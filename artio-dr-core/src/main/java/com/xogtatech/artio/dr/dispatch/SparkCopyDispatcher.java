/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.dispatch;

import com.xogtatech.artio.dr.audit.AuditWriter;
import com.xogtatech.artio.dr.common.BatchOutcome;
import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.CopyTask;
import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.daemon.ActiveComponent;
import com.xogtatech.artio.dr.delay.PathGroupEmitter;
import com.xogtatech.artio.dr.state.StateStore;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Direct in-memory dispatch of copy tasks to Spark executors.
 *
 * <p>Replaces the earlier Structured-Streaming + HDFS-task-queue design. Events
 * mature from the delay buffer → this dispatcher converts them to CopyTasks →
 * {@code sc.parallelize()} → {@code mapPartitions()} with per-partition thread
 * pool → {@code collect()} returns CopyCompletions → daemon records the batch
 * outcome to the audit subsystem.
 *
 * <p><b>No intermediate files.</b> No small-file problem. No Structured Streaming
 * framework overhead. Latency drops from ~10 seconds per cycle (5-sec trigger +
 * micro-batch round-trip) to typically under a second.
 *
 * <p><b>Implements {@link PathGroupEmitter}</b> — plugs in where {@code TaskWriter}
 * previously lived. The delay buffer sees no behavioral change.
 *
 * <p><b>Failover recovery:</b> every batch dispatched records its ID in ZK under
 * {@code /artio/dr/inflight/{batchId}} before the {@code collect()} blocks.
 * Normal completion clears the entry. If the daemon dies mid-collect, the new
 * active daemon reads the inflight set on start; orphaned batches are recorded
 * as FAILED in audit with a note that the catch-up mechanism will reconcile.
 *
 * <p><b>SparkContext lifetime:</b> one long-lived {@code JavaSparkContext} per
 * 30-minute window. The context is owned by the {@code SparkContextHolder}
 * (registered separately as an {@link ActiveComponent}). At window boundary,
 * the context is stopped cleanly (YARN sees SUCCEEDED) and a new one is created.
 * Path groups arriving during the brief restart window queue in the delay
 * buffer and dispatch once the new context is available.
 *
 * <p><b>Concurrency:</b> emissions from the delay buffer are serialized by the
 * buffer's dispatcher thread. This dispatcher therefore handles one batch at
 * a time — there's no need for internal synchronization. Spark handles
 * parallelism across executors; we don't parallelize at this layer.
 */
public final class SparkCopyDispatcher implements PathGroupEmitter, ActiveComponent {

    private static final Logger log = LoggerFactory.getLogger(SparkCopyDispatcher.class);

    /** Upper bound on partition count per batch. Keeps small batches from over-partitioning. */
    private static final int MAX_PARTITIONS_PER_BATCH = 64;

    /** Target number of tasks per partition — drives per-partition thread-pool sizing. */
    private static final int TASKS_PER_PARTITION_TARGET = 8;

    private final SparkContextHolder contextHolder;
    private final StateStore         stateStore;
    private final AuditWriter        auditWriter;
    private final com.xogtatech.artio.dr.sink.MetadataSink metadataSink;   // null-tolerant
    private final com.xogtatech.artio.dr.metrics.BatchOutcomeObserver metricsObserver; // null-tolerant
    private final List<String>       sinkNames;
    private final int                partitionConcurrency;  // thread pool per partition
    private final CopyPartitionFactory partitionFactory;

    private final AtomicBoolean running = new AtomicBoolean(false);

    /**
     * Routing keys whose tasks are currently executing, and the monitor guarding
     * them. A batch claims every key it touches before dispatching and releases
     * them once its metadata replay is done.
     *
     * <p>Emission is not single-threaded, despite what the batching model
     * suggests. The delay buffer emits on its own dispatcher thread, and the
     * catch-up coordinator emits straight into this dispatcher from the
     * leadership-transition thread — and the delay buffer is already running by
     * then, so live events and catch-up events overlap for the whole seed and
     * replay. Without this guard a catch-up COPY for a path can run against a
     * live DELETE for that same path, and the later writer decides the outcome
     * irrespective of txId.
     *
     * <p>Keys are per DR path, so batches touching disjoint paths never wait on
     * each other — which is the normal case.
     */
    private final Set<String> inFlightKeys = new HashSet<>();
    private final Object      keyLock      = new Object();

    /** Claim every routing key in {@code keys}, waiting for any already in flight. */
    private void acquireKeys(Set<String> keys) throws InterruptedException {
        if (keys.isEmpty()) return;
        synchronized (keyLock) {
            boolean waited = false;
            while (!Collections.disjoint(inFlightKeys, keys)) {
                if (!waited) {
                    log.debug("Deferring batch: {} of its paths are still in flight",
                              keys.stream().filter(inFlightKeys::contains).count());
                    waited = true;
                }
                keyLock.wait();
            }
            inFlightKeys.addAll(keys);
        }
    }

    private void releaseKeys(Set<String> keys) {
        if (keys.isEmpty()) return;
        synchronized (keyLock) {
            inFlightKeys.removeAll(keys);
            keyLock.notifyAll();
        }
    }

    public SparkCopyDispatcher(
            SparkContextHolder  contextHolder,
            StateStore          stateStore,
            AuditWriter         auditWriter,
            List<String>        sinkNames,
            int                 partitionConcurrency,
            CopyPartitionFactory partitionFactory) {
        this(contextHolder, stateStore, auditWriter, /*metadataSink*/ null, /*observer*/ null,
             sinkNames, partitionConcurrency, partitionFactory);
    }

    public SparkCopyDispatcher(
            SparkContextHolder  contextHolder,
            StateStore          stateStore,
            AuditWriter         auditWriter,
            com.xogtatech.artio.dr.sink.MetadataSink metadataSink,
            List<String>        sinkNames,
            int                 partitionConcurrency,
            CopyPartitionFactory partitionFactory) {
        this(contextHolder, stateStore, auditWriter, metadataSink, /*observer*/ null,
             sinkNames, partitionConcurrency, partitionFactory);
    }

    public SparkCopyDispatcher(
            SparkContextHolder  contextHolder,
            StateStore          stateStore,
            AuditWriter         auditWriter,
            com.xogtatech.artio.dr.sink.MetadataSink metadataSink,
            com.xogtatech.artio.dr.metrics.BatchOutcomeObserver metricsObserver,
            List<String>        sinkNames,
            int                 partitionConcurrency,
            CopyPartitionFactory partitionFactory) {
        this.contextHolder        = Objects.requireNonNull(contextHolder);
        this.stateStore           = Objects.requireNonNull(stateStore);
        this.auditWriter          = Objects.requireNonNull(auditWriter);
        this.metadataSink         = metadataSink;   // null = no metadata replay
        this.metricsObserver      = metricsObserver; // null = no prometheus counts
        this.sinkNames            = List.copyOf(Objects.requireNonNull(sinkNames));
        this.partitionConcurrency = partitionConcurrency;
        this.partitionFactory     = Objects.requireNonNull(partitionFactory);
    }

    @Override
    public String name() { return "SparkCopyDispatcher"; }

    @Override
    public void start() throws Exception {
        if (!running.compareAndSet(false, true)) return;
        // Reconcile any orphaned inflight batches from a previous daemon that crashed
        reconcileOrphanedInflight();
        log.info("SparkCopyDispatcher started (sinks={}, partitionConcurrency={})",
                 sinkNames, partitionConcurrency);
    }

    @Override
    public void stop() {
        if (!running.compareAndSet(true, false)) return;
        log.info("SparkCopyDispatcher stopped");
    }

    // ── PathGroupEmitter implementation ────────────────────────────────────

    @Override
    public void emit(String canonicalPath, List<CorrelatedEvent> events) throws Exception {
        if (!running.get()) {
            throw new IllegalStateException("SparkCopyDispatcher is not running");
        }
        if (events == null || events.isEmpty()) return;

        List<CopyTask> tasks = CopyTaskTranslator.translate(canonicalPath, events);
        tasks = expandSubtreeSyncs(tasks);
        tasks = collapseRedundant(tasks);
        if (tasks.isEmpty()) {
            // All metadata-only events. No data to copy, but there may still be
            // HMS events that need metadata replay (ALTER TABLE, schema-only changes).
            log.debug("Path group {} produced no copy tasks (all metadata-only)", canonicalPath);
            replayMetadataSafely(events, Collections.emptyList());
            return;
        }

        long firstTxId = tasks.get(0).getTxId();
        long lastTxId  = tasks.get(tasks.size() - 1).getTxId();
        String batchId = newBatchId(canonicalPath, firstTxId);
        Instant dispatchedAt = Instant.now();

        // Claim this batch's paths before doing anything observable. A competing
        // batch touching any of the same paths waits here rather than racing.
        Set<String> claimedKeys = new HashSet<>();
        for (CopyTask t : tasks) claimedKeys.add(t.routingKey());
        acquireKeys(claimedKeys);
        try {

            // Mark in-flight BEFORE the Spark call blocks — if we die mid-collect,
            // the new active daemon reconciles on start.
            stateStore.markInflight(batchId, canonicalPath, firstTxId, lastTxId);

            List<CopyCompletion> completions;
            contextHolder.beginJob();   // blocks context rotation for the duration of this batch
            try {
              try {
                completions = dispatchToSpark(batchId, tasks);
              } finally {
                contextHolder.endJob();
              }
            } catch (Throwable t) {
                // Spark itself failed (job aborted, SparkContext lost, YARN issue).
                // Record the whole batch as FAILED; catch-up will recover.
                // NO metadata replay — data isn't on DR, so applying metadata would
                // reference missing files.
                log.error("Spark dispatch failed for batch {} — recording as FAILED", batchId, t);
                completions = Collections.emptyList();
                BatchOutcome outcome = buildOutcomeFromSparkFailure(
                        batchId, canonicalPath, tasks, dispatchedAt, t);
                auditWriter.write(outcome);
                if (metricsObserver != null) metricsObserver.observe(outcome);
                stateStore.clearInflight(batchId);
                return;
            }

            BatchOutcome outcome = buildOutcome(
                    batchId, canonicalPath, tasks, completions, dispatchedAt);

            auditWriter.write(outcome);
            if (metricsObserver != null) {
                metricsObserver.observe(outcome);
                metricsObserver.observeCompletions(completions);
            }
            stateStore.clearInflight(batchId);

            // Metadata replay AFTER data copy confirmation. For OK and PARTIAL outcomes,
            // replay is safe for the txIds whose completions are OK; FAILED txIds are
            // skipped so we never point HMS at files that aren't there.
            replayMetadataSafely(events, completions);

            log.info("Dispatched batch {}: {} tasks × {} sinks = {} completions ({})",
                     batchId, tasks.size(), sinkNames.size(), completions.size(), outcome.getStatus());
        } finally {
            releaseKeys(claimedKeys);
        }
    }

    /**
     * Invoke {@link com.xogtatech.artio.dr.sink.MetadataSink#replay} for each
     * CorrelatedEvent in the batch that has an HMS component. Never throws —
     * metadata failures are logged and counted but do not fail the batch.
     *
     * <p>For {@code CORRELATED} events, we only replay the HMS event if all
     * copies for its HDFS txId succeeded. Partial copy failures mean the
     * metadata would reference non-existent files on the DR side — safer to
     * skip and let catch-up reconcile.
     *
     * <p>For {@code HMS_ONLY} events (ALTER TABLE etc.), we always replay —
     * these carry no file dependencies.
     */
    /**
     * Expand SUBTREE_SYNC tasks (filter-boundary moves into scope) into
     * per-file COPY tasks via a recursive listing of the source path on the
     * control plane. A single file expands to one COPY; a directory expands
     * to one COPY per file found. All expanded tasks inherit the sync's
     * txId, so a later live CLOSE on the same path (higher txId) sequences
     * behind it — the rename-then-modify race resolves to newest-wins
     * because COPY reads current source content at execution time.
     */
    private List<CopyTask> expandSubtreeSyncs(List<CopyTask> tasks) {
        boolean any = false;
        for (CopyTask t : tasks) {
            if (t.getOp() == CopyTask.Op.SUBTREE_SYNC) { any = true; break; }
        }
        if (!any) return tasks;

        List<CopyTask> out = new ArrayList<>(tasks.size());
        for (CopyTask t : tasks) {
            if (t.getOp() != CopyTask.Op.SUBTREE_SYNC) {
                out.add(t);
                continue;
            }
            try {
                java.net.URI uri = java.net.URI.create(t.getSrcPath());
                org.apache.hadoop.fs.FileSystem fs = org.apache.hadoop.fs.FileSystem.get(
                        uri, new org.apache.hadoop.conf.Configuration());
                org.apache.hadoop.fs.Path p = new org.apache.hadoop.fs.Path(uri);
                if (!fs.exists(p)) {
                    // Renamed and already gone again — a later UNLINK owns it.
                    log.info("SUBTREE_SYNC source vanished before expansion: {}", t.getSrcPath());
                    continue;
                }
                org.apache.hadoop.fs.FileStatus st = fs.getFileStatus(p);
                if (st.isFile()) {
                    out.add(copyOf(t, t.getSrcPath(), st.getLen()));
                } else {
                    int n = 0;
                    org.apache.hadoop.fs.RemoteIterator<org.apache.hadoop.fs.LocatedFileStatus> it =
                            fs.listFiles(p, /*recursive*/ true);
                    while (it.hasNext()) {
                        org.apache.hadoop.fs.LocatedFileStatus f = it.next();
                        out.add(copyOf(t, f.getPath().toUri().toString(), f.getLen()));
                        n++;
                    }
                    log.info("SUBTREE_SYNC expanded {} -> {} file copies", t.getSrcPath(), n);
                }
            } catch (Exception e) {
                log.error("SUBTREE_SYNC expansion failed for {} — subtree will be reconciled " +
                          "by catch-up", t.getSrcPath(), e);
            }
        }
        return out;
    }


    /**
     * Reduce each path's task sequence to the work that still has an effect.
     *
     * <p>A COPY reads the source at execution time, not event time, so when a
     * path has several COPYs in one group only the last one means anything — the
     * earlier ones would each read the same current content. And when a path's
     * final operation is a DELETE, every COPY before it is not merely redundant
     * but actively harmful: the source is already gone by dispatch, so the copy
     * fails with {@code FileNotFoundException}, marks the batch FAILED, and —
     * because metadata replay is gated on the batch — blocks unrelated metadata
     * for that group. A scratch file written and removed inside one window is
     * enough to trigger it, and a five-minute window makes that ordinary.
     *
     * <p>Only COPY, MKDIR and SET_ATTRS are dropped ahead of a terminal DELETE.
     * RENAME is always kept: it also removes its source, which lives under a
     * different routing key and so is not represented in this group — dropping
     * it would strand that file on DR.
     *
     * <p>Ordering is preserved, and tasks are already txId-ordered per key by
     * the delay buffer.
     */
    private static List<CopyTask> collapseRedundant(List<CopyTask> tasks) {
        if (tasks.size() < 2) return tasks;

        java.util.Map<String, List<CopyTask>> byKey = new java.util.LinkedHashMap<>();
        for (CopyTask t : tasks) {
            byKey.computeIfAbsent(t.routingKey(), k -> new ArrayList<>()).add(t);
        }

        Set<CopyTask> drop = java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>());
        for (List<CopyTask> group : byKey.values()) {
            if (group.size() < 2) continue;
            group.sort(java.util.Comparator.comparingLong(CopyTask::getTxId));

            int lastDelete = -1;
            for (int i = 0; i < group.size(); i++) {
                if (group.get(i).getOp() == CopyTask.Op.DELETE) lastDelete = i;
            }
            if (lastDelete >= 0) {
                for (int i = 0; i < lastDelete; i++) {
                    CopyTask.Op op = group.get(i).getOp();
                    if (op == CopyTask.Op.COPY || op == CopyTask.Op.MKDIR || op == CopyTask.Op.SET_ATTRS) {
                        drop.add(group.get(i));
                    }
                }
            }
            // Among the COPYs that survive, keep only the newest.
            CopyTask newestCopy = null;
            for (CopyTask t : group) {
                if (t.getOp() == CopyTask.Op.COPY && !drop.contains(t)) newestCopy = t;
            }
            if (newestCopy != null) {
                for (CopyTask t : group) {
                    if (t.getOp() == CopyTask.Op.COPY && t != newestCopy) drop.add(t);
                }
            }
        }
        if (drop.isEmpty()) return tasks;

        List<CopyTask> out = new ArrayList<>(tasks.size() - drop.size());
        for (CopyTask t : tasks) {
            if (!drop.contains(t)) out.add(t);
        }
        log.debug("Collapsed {} redundant tasks ({} -> {})", drop.size(), tasks.size(), out.size());
        return out;
    }

    private static CopyTask copyOf(CopyTask template, String filePath, long size) {
        return new CopyTask(template.getTxId(), CopyTask.Op.COPY,
                filePath, null, size, Collections.emptyList(),
                template.getCanonicalTablePath(), template.getDatabaseName(),
                template.getTableName(), template.getPartitionSpec());
    }

    // Package-private for test: the HMS-after-data invariant is not otherwise
    // reachable without a live Spark context and a real metastore.
    void replayMetadataSafely(List<CorrelatedEvent> events,
                                       List<CopyCompletion> completions) {
        if (metadataSink == null) return;

        // Index completions by txId → list of completions (one per sink)
        java.util.Map<Long, List<CopyCompletion>> completionsByTxId = new java.util.HashMap<>();
        long failedCopyCount = 0;
        for (CopyCompletion cc : completions) {
            completionsByTxId.computeIfAbsent(cc.getTxId(), k -> new ArrayList<>()).add(cc);
            if (cc.getStatus() == CopyCompletion.Status.FAILED) failedCopyCount++;
        }
        // Batch-level data dependency for HMS_ONLY events — see the HMS_ONLY
        // branch below for why the batch is the right granularity.
        final boolean batchHadCopyFailure = failedCopyCount > 0;

        for (CorrelatedEvent ce : events) {
            if (ce.getHmsEvent() == null) continue;   // HDFS_ONLY — no metadata to replay

            List<CopyCompletion> related;
            switch (ce.getForm()) {
                case HMS_ONLY:
                    // No single copy owns this event, but the batch does. HMS
                    // commit is the LAST step of any write job — Hive and Spark
                    // land every data file before touching the metastore — so an
                    // HMS event's data is, by construction, the copies in this
                    // batch plus those in batches already completed. Batches are
                    // dispatched serially by the delay buffer's single thread and
                    // a path group flushes on its oldest event, so a later-arriving
                    // HMS event is never in an earlier batch than its data.
                    //
                    // That makes the batch a sufficient dependency: if any copy
                    // here failed, the files this metadata would point at are not
                    // all on DR, and applying it would publish a table referencing
                    // data that does not exist.
                    if (batchHadCopyFailure) {
                        log.warn("Skipping metadata replay for HMS event {} — {} copies " +
                                 "failed in this batch. HMS commits after its data, so the " +
                                 "batch is this event's data dependency; replaying now would " +
                                 "point DR metadata at files that are not there.",
                                 ce.getHmsEvent().getEventId(), failedCopyCount);
                        continue;
                    }
                    related = Collections.emptyList();
                    break;
                case CORRELATED: {
                    long hdfsTxId = ce.getHdfsEvent().getTxId();
                    related = completionsByTxId.getOrDefault(hdfsTxId, Collections.emptyList());
                    // Skip replay if ANY related completion failed — data isn't
                    // complete on DR, so referencing it in metadata is wrong.
                    boolean anyFailed = related.stream()
                            .anyMatch(c -> c.getStatus() == CopyCompletion.Status.FAILED);
                    if (anyFailed) {
                        log.warn("Skipping metadata replay for HMS event {} (txId={}) — " +
                                 "{} related copies had failures",
                                 ce.getHmsEvent().getEventId(), hdfsTxId,
                                 related.stream().filter(c -> c.getStatus() == CopyCompletion.Status.FAILED).count());
                        continue;
                    }
                    break;
                }
                default:
                    continue;
            }

            try {
                metadataSink.replay(ce.getHmsEvent(), related);
            } catch (Throwable t) {
                log.warn("Metadata sink '{}' failed for HMS event {} — continuing. " +
                         "Event will need operator reconciliation.",
                         metadataSink.name(), ce.getHmsEvent().getEventId(), t);
            }
        }
    }

    // ── Spark dispatch ─────────────────────────────────────────────────────

    private List<CopyCompletion> dispatchToSpark(String batchId, List<CopyTask> tasks) {
        FlatMapFunction<Iterator<List<CopyTask>>, CopyCompletion> fn =
                partitionFactory.create(partitionConcurrency);

        if (fn == null) {
            // Control-plane-only mode (no artio-dr-spark on classpath / no sinks
            // configured). Synthesize SKIPPED completions so BatchOutcome shows
            // the batch flowed through the pipeline without attempting I/O.
            List<CopyCompletion> synthetic = new ArrayList<>(tasks.size());
            for (CopyTask t : tasks) {
                synthetic.add(new CopyCompletion(
                        t.getTxId(),
                        CopyCompletion.Status.SKIPPED,
                        "NONE",
                        null,
                        0L,
                        null,
                        "No CopySink configured — control-plane-only mode",
                        Instant.now()));
            }
            return synthetic;
        }

        List<List<CopyTask>> groups = groupByRoutingKey(tasks);

        JavaSparkContext sc = contextHolder.get();
        int partitions = computePartitionCount(groups.size());
        // The RDD element is a whole path-group, not a task. That is what keeps
        // same-path tasks together: Spark may place groups on any executor, but
        // it can never split one across two.
        JavaRDD<List<CopyTask>> rdd = sc.parallelize(groups, partitions);
        JavaRDD<CopyCompletion> completionsRdd = rdd.mapPartitions(fn);
        return completionsRdd.collect();
    }

    /**
     * Bucket tasks by {@link CopyTask#routingKey()}, each bucket ordered by txId.
     *
     * <p>Tasks that mutate the same DR path must not run concurrently — the last
     * writer wins irrespective of txId, so a DELETE racing its own COPY silently
     * discards replicated data. Grouping makes the path the unit of dispatch:
     * every task for a path travels together, and the executor walks each group
     * in txId order. Distinct paths still run fully in parallel, so throughput is
     * unchanged for the common case of one task per path.
     *
     * <p>Insertion order of first appearance is preserved, keeping batches
     * deterministic for a given event sequence.
     */
    private static List<List<CopyTask>> groupByRoutingKey(List<CopyTask> tasks) {
        java.util.Map<String, List<CopyTask>> byKey = new java.util.LinkedHashMap<>();
        for (CopyTask t : tasks) {
            byKey.computeIfAbsent(t.routingKey(), k -> new ArrayList<>()).add(t);
        }
        List<List<CopyTask>> groups = new ArrayList<>(byKey.size());
        for (List<CopyTask> g : byKey.values()) {
            if (g.size() > 1) {
                g.sort(java.util.Comparator.comparingLong(CopyTask::getTxId));
            }
            groups.add(g);
        }
        return groups;
    }

    private int computePartitionCount(int groupCount) {
        int byTarget = Math.max(1, groupCount / TASKS_PER_PARTITION_TARGET);
        return Math.min(byTarget, MAX_PARTITIONS_PER_BATCH);
    }

    // ── Outcome construction ───────────────────────────────────────────────

    private BatchOutcome buildOutcome(
            String batchId, String canonicalPath, List<CopyTask> tasks,
            List<CopyCompletion> completions, Instant dispatchedAt) {

        long totalBytes = 0L;
        List<Long> failedTxIds = new ArrayList<>();
        String failureSample = null;

        // Use Set to dedup across sinks — a txId is "failed" if ANY sink failed it.
        Set<Long> failedSet = new HashSet<>();

        for (CopyCompletion cc : completions) {
            if (cc.getStatus() == CopyCompletion.Status.OK) {
                totalBytes += cc.getBytesTransferred();
            } else if (cc.getStatus() == CopyCompletion.Status.FAILED) {
                if (failedSet.add(cc.getTxId())) {
                    failedTxIds.add(cc.getTxId());
                }
                if (failureSample == null && cc.getErrorMessage() != null) {
                    failureSample = cc.getErrorMessage();
                }
            }
            // SKIPPED is neither OK nor FAILED — treated as non-contributory
        }

        BatchOutcome.Status status;
        int distinctTasks = tasks.size();
        int failedDistinct = failedSet.size();
        if (failedDistinct == 0)                 status = BatchOutcome.Status.OK;
        else if (failedDistinct == distinctTasks) status = BatchOutcome.Status.FAILED;
        else                                      status = BatchOutcome.Status.PARTIAL;

        return new BatchOutcome(
                batchId, canonicalPath,
                tasks.get(0).getTxId(),
                tasks.get(tasks.size() - 1).getTxId(),
                tasks.size(),
                dispatchedAt,
                Instant.now(),
                status,
                sinkNames,
                totalBytes,
                failedTxIds,
                failureSample,
                null);  // spillPath is filled in by the AuditWriter layer if it decides to spill
    }

    private BatchOutcome buildOutcomeFromSparkFailure(
            String batchId, String canonicalPath, List<CopyTask> tasks,
            Instant dispatchedAt, Throwable sparkError) {
        List<Long> allTxIds = new ArrayList<>(tasks.size());
        for (CopyTask t : tasks) allTxIds.add(t.getTxId());
        return new BatchOutcome(
                batchId, canonicalPath,
                tasks.get(0).getTxId(),
                tasks.get(tasks.size() - 1).getTxId(),
                tasks.size(),
                dispatchedAt,
                Instant.now(),
                BatchOutcome.Status.FAILED,
                sinkNames,
                0L,
                allTxIds,
                "Spark dispatch failure: " + sparkError.getClass().getSimpleName()
                        + ": " + sparkError.getMessage(),
                null);
    }

    // ── Batch ID ───────────────────────────────────────────────────────────

    /** Format: {@code b-{millis}-{path-hash-8}-{uuid-4}}. Sortable, unique, debuggable. */
    private static String newBatchId(String canonicalPath, long firstTxId) {
        int hash = Math.abs(canonicalPath.hashCode());
        return String.format("b-%d-%08x-%s",
                System.currentTimeMillis(),
                hash,
                UUID.randomUUID().toString().substring(0, 4));
    }

    // ── Orphaned inflight reconciliation ───────────────────────────────────

    private void reconcileOrphanedInflight() {
        try {
            Set<String> orphans = stateStore.readInflightBatchIds();
            if (orphans.isEmpty()) {
                log.info("No orphaned in-flight batches to reconcile");
                return;
            }
            log.warn("Found {} orphaned in-flight batches from previous daemon instance: {}",
                     orphans.size(), orphans);
            for (String batchId : orphans) {
                BatchOutcome orphan = new BatchOutcome(
                        batchId,
                        "__unknown__",
                        -1, -1, 0,
                        Instant.now(), Instant.now(),
                        BatchOutcome.Status.FAILED,
                        sinkNames,
                        0L,
                        List.of(),
                        "Orphaned in-flight batch from previous daemon instance; " +
                        "HDFS-level catch-up will reconcile any missed events.",
                        null);
                auditWriter.write(orphan);
                if (metricsObserver != null) metricsObserver.observe(orphan);
                stateStore.clearInflight(batchId);
            }
        } catch (Exception e) {
            log.error("Failed to reconcile orphaned inflight batches — continuing startup", e);
        }
    }

    // ── Partition-factory injection point ──────────────────────────────────

    /**
     * Injection point for the executor-side partition function. The Scala side
     * provides a concrete implementation in {@code artio-dr-spark}; the daemon
     * side uses this interface to stay Scala-free.
     */
    @FunctionalInterface
    public interface CopyPartitionFactory {
        /**
         * @param concurrency how many path-groups one partition may execute at once
         * @return a function over path-groups. Each element is all the tasks for a
         *         single DR path, ordered by txId; the implementation must execute
         *         a group's tasks sequentially in that order, and may run distinct
         *         groups concurrently.
         */
        FlatMapFunction<Iterator<List<CopyTask>>, CopyCompletion> create(int concurrency);
    }
}
