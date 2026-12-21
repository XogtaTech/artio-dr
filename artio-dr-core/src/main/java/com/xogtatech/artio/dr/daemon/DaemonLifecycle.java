// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import com.xogtatech.artio.dr.admin.AdminHttpServer;
import com.xogtatech.artio.dr.admin.HealthCheck;
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.HaRole;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.ha.LeaderChangeListener;
import com.xogtatech.artio.dr.ha.LeaderElector;
import com.xogtatech.artio.dr.state.CuratorFactory;
import com.xogtatech.artio.dr.state.StateStore;
import com.xogtatech.artio.dr.state.ZkStateStore;
import com.xogtatech.artio.dr.source.EventSource;
import com.xogtatech.artio.dr.source.InotifyEventSource;
import com.xogtatech.artio.dr.stream.EventCorrelator;
import com.xogtatech.artio.dr.stream.HmsEventStream;
import com.xogtatech.artio.dr.delay.DelayBuffer;
import com.xogtatech.artio.dr.audit.AuditSubsystem;
import com.xogtatech.artio.dr.audit.AuditWriter;
import com.xogtatech.artio.dr.dispatch.SparkCopyDispatcher;
import com.xogtatech.artio.dr.dispatch.SparkContextHolder;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.imps.CuratorFrameworkState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Orchestrates daemon startup, shutdown, and role transitions.
 *
 * <p>Responsible for wiring together all long-lived components in the correct order
 * and tearing them down cleanly on shutdown. This class owns:
 * <ul>
 *     <li>{@link CuratorFramework} — shared ZK client
 *     <li>{@link StateStore}       — persistent daemon state
 *     <li>{@link LeaderElector}    — HA role management
 *     <li>{@link AdminHttpServer}  — operator control plane
 * </ul>
 *
 * <p>In Drop 1, active-node role transitions are observed and logged but do not
 * yet start event streams, delay buffers, or Spark job management — those arrive
 * in subsequent drops and will register themselves as {@link ActiveComponent}s.
 *
 * <p>Lifecycle:
 * <pre>
 *   start()
 *     ├── Curator.start()
 *     ├── StateStore.start()        (creates ZK paths if absent)
 *     ├── LeaderElector.start()     (begins participating in election)
 *     └── AdminHttpServer.start()
 *
 *   onBecameActive()                (callback from LeaderElector)
 *     ├── read watermarks from StateStore
 *     ├── decide catch-up vs live   (Drop 5 will implement)
 *     └── start ActiveComponents    (Drops 2+ will register these)
 *
 *   onLostLeadership()
 *     └── stop ActiveComponents (safe to call even if none started)
 *
 *   stop()
 *     ├── writePhase(STOPPING)
 *     ├── stop ActiveComponents
 *     ├── AdminHttpServer.close()
 *     ├── LeaderElector.close()     (releases leader lock)
 *     ├── StateStore.close()
 *     └── Curator.close()
 * </pre>
 */
public class DaemonLifecycle implements LeaderChangeListener, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(DaemonLifecycle.class);

    private final DaemonConfig config;
    private final long startTimeMs = System.currentTimeMillis();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private CuratorFramework curator;
    private StateStore stateStore;
    private LeaderElector leaderElector;
    private AdminHttpServer adminServer;

    /**
     * Placeholder for the composite of active-only components (event streams,
     * delay buffer, Spark job manager). Drops 2+ will replace this with a real
     * {@code ActiveComponentRegistry}.
     */
    private volatile ActiveComponentSet activeComponents;

    /** Runs once on each leadership acquisition, before live sources start. */
    private volatile com.xogtatech.artio.dr.catchup.CatchupCoordinator catchupCoordinator;

    private volatile com.xogtatech.artio.dr.metrics.ArtioDrMetrics metrics;
    private volatile com.xogtatech.artio.dr.metrics.MetricsHttpServer metricsServer;

    /**
     * Shared across both live filtering wrappers. Mirrored into the Prometheus
     * {@code artio_dr_events_filtered_total} counter by the metrics poller.
     * A LongAdder is used because the filter wrappers increment on the hot
     * path — LongAdder beats AtomicLong under write contention.
     */
    private final java.util.concurrent.atomic.LongAdder droppedEventsCounter =
            new java.util.concurrent.atomic.LongAdder();

    private volatile KerberosLogin kerberosLogin;

    public DaemonLifecycle(DaemonConfig config) {
        this.config = Objects.requireNonNull(config, "config");
    }

    // ── Startup ────────────────────────────────────────────────────────────

    public void start() throws Exception {
        if (!running.compareAndSet(false, true)) {
            throw new IllegalStateException("DaemonLifecycle already started");
        }

        log.info("Artio DR daemon starting  version=0.1.0  host={}", hostname());
        log.info("Config summary: primary.nn={} dr.nn={} zk={} zkNs={} hdfsWorkDir={}",
                 config.getPrimaryNameNodeUri(), config.getDrNameNodeUri(),
                 config.getZkConnect(), config.getZkNamespace(), config.getHdfsWorkDir());

        // 0. Kerberos login — MUST precede any FileSystem/HdfsAdmin/metastore
        //    client construction so those clients inherit the keytab UGI.
        kerberosLogin = KerberosLogin.loginIfConfigured(
                new org.apache.hadoop.conf.Configuration(),
                config.getKerberosPrincipal(), config.getKerberosKeytab());

        // 1. ZooKeeper client
        curator = CuratorFactory.create(config);
        curator.start();
        log.info("Curator started. Waiting for ZK connection...");
        boolean connected = curator.blockUntilConnected(
                config.getZkConnectionTimeoutMs(), java.util.concurrent.TimeUnit.MILLISECONDS);
        if (!connected) {
            throw new IllegalStateException(
                "ZK connect timeout after " + config.getZkConnectionTimeoutMs() + "ms");
        }
        log.info("ZK connected");

        // 2. State store
        stateStore = new ZkStateStore(curator);
        stateStore.start();
        stateStore.writePhase(DaemonPhase.STARTING);

        // 3. Leader election
        leaderElector = new LeaderElector(curator, hostname());
        leaderElector.setListener(this);

        // 4. Active components — registered in dependency order.
        //
        //    Pipeline shape:
        //        EventSource ──┐
        //                       ├──→ EventCorrelator ──→ DelayBuffer ──→ TaskWriter
        //        HmsEventStream ┘                                            │
        //                                                                     ▼
        //                                                       /artio-dr/stream/tasks/
        //                                                                     │
        //                                                                     ▼
        //                                                       Spark Streaming (Drop 4)
        //
        //    Registration order matches startup order; shutdown is reverse.
        //
        //    On START: AuditWriter → SparkContextHolder → SparkCopyDispatcher →
        //              DelayBuffer → Correlator → Sources.
        //    Sources start last so no events arrive before their downstream
        //    can accept them.
        //
        //    On STOP: Sources first (stop producing), then Correlator (flush
        //    pending), then DelayBuffer (flush staged groups), then Dispatcher
        //    (reject new emits), then SparkContextHolder (stop SparkContext),
        //    then AuditWriter (final flush).
        activeComponents = new ActiveComponentSet();

        // 4a. Audit subsystem. Built first so the dispatcher has a writer
        //     available at construction. When audit.enabled = false, returns
        //     a NoOpAuditWriter that doesn't touch a DB at all.
        AuditWriter auditWriter = AuditSubsystem.build(
                config.getAuditConfig(),
                java.net.URI.create(config.getPrimaryNameNodeUri()));

        // 4b. SparkContextHolder — owns the long-lived JavaSparkContext. On
        //     window boundary it stops cleanly (YARN sees SUCCEEDED) and a
        //     new context is created. Dispatcher calls holder.get() per batch.
        SparkContextHolder sparkHolder = new SparkContextHolder(
                "artio-dr-copy",
                config.getSparkMaster(),
                config.getSparkDeployMode(),
                config.getSparkJobWindowMs(),
                config.getSparkConfProps());

        // 4c. SparkCopyDispatcher — replaces the old TaskWriter. Translates
        //     matured path groups into CopyTasks and hands them directly to
        //     Spark via sc.parallelize + mapPartitions, collecting completions
        //     back on the driver. No intermediate files, no Structured Streaming.
        //
        //     The sink list and partition factory are injected by the daemon
        //     assembly point — see the Drop-5-era CopySinkFactory on the Spark
        //     side, which constructs concrete sinks from the config.
        //
        //     Until the daemon assembly point wires real sinks (this happens
        //     where the daemon is bundled with artio-dr-spark on the driver's
        //     classpath), we use an empty sink list — dispatcher will still
        //     record BatchOutcomes, just with zero completions. This lets the
        //     control plane run end-to-end for integration testing on the
        //     daemon's own unit tests.
        java.util.List<String>                sinkNames        = config.getSinkNames();
        SparkCopyDispatcher.CopyPartitionFactory partitionFactory = config.getCopyPartitionFactory();

        // Build metadata sink (null-tolerant — if no sinks configured, the
        // dispatcher skips metadata replay).
        com.xogtatech.artio.dr.sink.MetadataSink metadataSink = buildMetadataSink();

        // Build Prometheus metrics registry + batch-outcome observer. Must
        // exist before the dispatcher so the observer can be passed in.
        this.metrics = new com.xogtatech.artio.dr.metrics.ArtioDrMetrics();
        // Published once at startup: the configured policy does not change
        // while the daemon runs, and an operator reading lag needs the window
        // it is measured against on the same dashboard. Without it a lag of
        // five minutes looks alarming when it is exactly what was asked for.
        this.metrics.delayWindowSeconds.set(config.getDelayWindowMs() / 1000.0);
        this.metrics.delayBatchWindowSeconds.set(config.getDelayBatchWindowMs() / 1000.0);
        com.xogtatech.artio.dr.metrics.BatchOutcomeObserver metricsObserver =
                new com.xogtatech.artio.dr.metrics.BatchOutcomeObserver(metrics);

        SparkCopyDispatcher dispatcher = new SparkCopyDispatcher(
                sparkHolder,
                stateStore,
                auditWriter,
                metadataSink,
                metricsObserver,
                sinkNames,
                config.getPartitionConcurrency(),
                partitionFactory);

        // 4d. Delay buffer — holds events for the configured window, orders by
        //     canonical path and txId, flushes matured groups to the dispatcher.
        DelayBuffer delayBuffer = new DelayBuffer(
                config.getDelayWindowMs(),
                config.getDelayBatchWindowMs(),
                config.getDelayOverridesByDatabase(),
                dispatcher);

        // 4e. Event correlator — pairs HDFS + HMS events within the correlation
        //     window and feeds CorrelatedEvents into the delay buffer.
        EventCorrelator correlator = new EventCorrelator(
                config.getCorrelationWindowMs(),
                delayBuffer);

        // 4f. Catch-up coordinator — runs once per leadership acquisition,
        //     between phase-1 (dispatcher up) and phase-2 (event sources up).
        //     Picks strategy based on persisted watermark + edit-log retention.
        //
        //     The emitter bypasses DelayBuffer and hands events straight to
        //     the dispatcher. During catch-up, live replication is not yet
        //     on (sources haven't started), so there's no ordering conflict
        //     with live events.
        //     Hive ACID tables are withheld from every continuous path — the
        //     live HDFS and HMS streams below and catch-up's file events here —
        //     as HmsBootstrapper has always withheld them from the bootstrap.
        //     A file copy cannot carry Hive transaction state.
        com.xogtatech.artio.dr.stream.AcidTableGuard acidGuard =
                new com.xogtatech.artio.dr.stream.AcidTableGuard(
                        stateStore, config.getAcidAction(),
                        stream -> metrics.acidSkippedTotal.labels(stream).inc());

        com.xogtatech.artio.dr.catchup.CatchupEventEmitter catchupEmitter =
                (canonicalPath, events) -> {
                    java.util.List<com.xogtatech.artio.dr.common.CorrelatedEvent> kept =
                            acidGuard.filterCatchup(events);
                    if (!kept.isEmpty()) dispatcher.emit(canonicalPath, kept);
                };

        com.xogtatech.artio.dr.catchup.CatchupConfig catchupConfig =
                config.getCatchupConfig();

        com.xogtatech.artio.dr.catchup.EditLogByteSource editLogByteSource =
                buildEditLogByteSource(catchupConfig);

        // The global path filter — parsed from YAML and shared across live
        // Inotify, live HMS, FSImage seeding, edit-log replay, and DistCp
        // rescue. Single source of truth for "what belongs in DR."
        com.xogtatech.artio.dr.common.PathFilter catchupPathFilter = config.getPathFilter();

        com.xogtatech.artio.dr.catchup.FSImageSeedingStrategy seedingStrategy =
                new com.xogtatech.artio.dr.catchup.FSImageSeedingStrategy(
                        java.net.URI.create(config.getPrimaryNameNodeUri()),
                        catchupConfig,
                        stateStore,
                        catchupPathFilter);

        com.xogtatech.artio.dr.catchup.EditLogReplayStrategy replayStrategy =
                new com.xogtatech.artio.dr.catchup.EditLogReplayStrategy(
                        editLogByteSource,
                        stateStore,
                        catchupConfig.editLogSource.name(),
                        catchupPathFilter);

        com.xogtatech.artio.dr.catchup.DistCpRescueStrategy distcpStrategy =
                new com.xogtatech.artio.dr.catchup.DistCpRescueStrategy(
                        java.net.URI.create(config.getPrimaryNameNodeUri()),
                        java.net.URI.create(config.getDrNameNodeUri()),
                        catchupConfig,
                        stateStore,
                        catchupConfig.fsImageIncludePaths,
                        editLogByteSource,
                        catchupPathFilter);

        // DistCp cannot serve WORM sinks (no generation suffixes, no journal,
        // in-place writes rejected by immutability policies). Route rescue
        // per sink class: DistCp for OVERWRITE mirrors, seed replay through
        // the normal pipeline for WORM targets.
        com.xogtatech.artio.dr.catchup.CatchupStrategy rescueStrategy =
                config.hasWormCopySinks()
                        ? new com.xogtatech.artio.dr.catchup.SinkAwareRescueStrategy(
                                distcpStrategy, seedingStrategy,
                                /*hasWorm*/ true, config.hasOverwriteCopySinks())
                        : distcpStrategy;

        this.catchupCoordinator = new com.xogtatech.artio.dr.catchup.CatchupCoordinator(
                stateStore, catchupEmitter,
                seedingStrategy, replayStrategy, rescueStrategy,
                metrics);

        // 4g. Catch-up trigger — fires when the live edit-log reader notices
        //     that retention has been exceeded MID-STREAM (not at startup).
        //     Response: resign leadership. The new active daemon restarts and
        //     runs the full coordinator chain from scratch, which will land on
        //     DistCp rescue and recover cleanly.
        EventSource.CatchUpTrigger catchUpTrigger = (reqTxId, curTxId) -> {
            log.error("Live catch-up required (requested txId={}, current minimum={}). " +
                    "Resigning leadership; the new active daemon will run the " +
                    "catch-up coordinator on startup.", reqTxId, curTxId);
            try { leaderElector.resign(); } catch (Exception e) {
                log.error("Resignation after catch-up trigger failed", e);
            }
        };

        // 4g. HDFS event source. Drop 2b will switch to config-driven EDIT_LOG /
        //     INOTIFY selection once QjmJournalNodeReader's wire code is in place.
        //
        //     The source's sink is wrapped with a path-filter so excluded events
        //     are dropped at the earliest possible point. The same filter is
        //     applied in catch-up strategies — one operator config, one filter
        //     semantics across every ingestion path.
        com.xogtatech.artio.dr.common.PathFilter pathFilter = config.getPathFilter();
        log.info("Path filter: {}", pathFilter);
        // The translator needs the filter for RENAME boundary translation
        // (move-into-scope → COPY, move-out-of-scope → DELETE).
        com.xogtatech.artio.dr.dispatch.CopyTaskTranslator.setPathFilter(pathFilter);

        EventSource hdfsSource = new InotifyEventSource(
                java.net.URI.create(config.getPrimaryNameNodeUri()),
                stateStore,
                com.xogtatech.artio.dr.common.FilteringEventSinks.hdfsFiltering(
                        acidGuard.hdfs(correlator::acceptHdfs), pathFilter, droppedEventsCounter),
                config.getCheckpointIntervalEvents(),
                config.getCheckpointIntervalMs(),
                catchUpTrigger);

        // 4h. HMS event source — also wrapped with the filter.
        HmsEventStream hmsStream = new HmsEventStream(
                config.getPrimaryHmsUri(),
                stateStore,
                com.xogtatech.artio.dr.common.FilteringEventSinks.hmsFiltering(
                        acidGuard.hms(correlator::acceptHms), pathFilter, droppedEventsCounter));

        // Registration order = startup order.
        activeComponents.register(auditWriter);
        activeComponents.register(sparkHolder);
        activeComponents.register(dispatcher);
        activeComponents.register(delayBuffer);
        activeComponents.register(correlator);
        activeComponents.register(hdfsSource);
        activeComponents.register(hmsStream);

        // 5. Admin HTTP server
        adminServer = new AdminHttpServer(
                config.getAdminHttpPort(),
                this::currentHealth,
                this::handleResign,
                newEventId -> {
                    com.xogtatech.artio.dr.common.Watermarks current = stateStore.readWatermarks();
                    com.xogtatech.artio.dr.common.Watermarks updated = current.withHmsEventId(newEventId);
                    stateStore.writeWatermarks(updated);
                    log.warn("HMS watermark RESET by operator: {} -> {} (post-bootstrap or gap ack). " +
                             "Restart daemon to resume HMS replay from the new id.",
                             current.getLastHmsEventId(), newEventId);
                    return updated.getLastHmsEventId();
                },
                config.getAdminBindAddress(),
                config.getAdminToken(),
                config.getAdminTls());
        adminServer.setWatermarkProvider(stateStore::readWatermarks);
        adminServer.start();

        // 5b. Prometheus metrics HTTP server + gauge poller
        metricsServer = new com.xogtatech.artio.dr.metrics.MetricsHttpServer(
                config.getMetricsPort(), metrics.registry(),
                config.getMetricsBindAddress(), config.getMetricsToken(), config.getMetricsTls());
        metricsServer.start();
        com.xogtatech.artio.dr.metrics.ArtioDrMetrics.PollSources pollSources =
                new com.xogtatech.artio.dr.metrics.ArtioDrMetrics.PollSources();
        pollSources.auditWriter = auditWriter;
        pollSources.stateStore  = stateStore;
        pollSources.isLeader    = () -> leaderElector != null && leaderElector.isLeader();
        pollSources.droppedEventsAdder = droppedEventsCounter;
        pollSources.pendingLagMillis   = delayBuffer::oldestPendingAgeMillis;
        metrics.startPolling(pollSources);

        // 6. Start leader election last — callbacks may fire immediately
        leaderElector.start();
        log.info("Artio DR daemon startup complete. Awaiting role assignment.");
    }

    // ── Role transitions ───────────────────────────────────────────────────

    @Override
    public void onBecameActive() {
        log.info("Role transition: ACTIVE");
        if (metrics != null) metrics.daemonFailoverEventsTotal.inc();
        try {
            Watermarks wm = stateStore.readWatermarks();
            log.info("Resumed watermarks: {}", wm);
            stateStore.writePhase(DaemonPhase.STARTING);

            // Phase 1: start the dispatch pipeline (audit → spark holder → dispatcher
            //          → delay buffer → correlator). The catch-up coordinator feeds
            //          events directly into the dispatcher, bypassing the delay buffer,
            //          but the buffer and correlator still need to be up because live
            //          events arriving concurrently during a long catch-up window must
            //          land somewhere safe.
            int lastPhase1Index = activeComponents.startUpTo("EventCorrelator");

            // Phase 1.5: run the catch-up chain to completion.
            //            The coordinator picks FSImage seed / edit-log replay / DistCp
            //            rescue based on the persisted watermark and edit-log retention.
            //            Blocks until the watermark is current or the chain fails.
            if (catchupCoordinator != null) {
                log.info("Starting catch-up chain…");
                long finalTxId = catchupCoordinator.runToLive();
                log.info("Catch-up complete. Final watermark txId={}", finalTxId);
            } else {
                log.warn("No catch-up coordinator configured — skipping. " +
                         "Live replication will start from the persisted watermark " +
                         "(or bootstrap state if none).");
                stateStore.writePhase(DaemonPhase.LIVE);
            }

            // Phase 2: start live event sources. After this, real-time events begin
            //          flowing through correlator → delay buffer → dispatcher.
            activeComponents.startRemainder(lastPhase1Index);

            log.info("Daemon fully active. Live replication in progress.");
        } catch (Exception e) {
            log.error("Failure during ACTIVE transition — resigning leadership", e);
            try { leaderElector.resign(); } catch (Exception ignore) {}
        }
    }

    @Override
    public void onLostLeadership() {
        log.info("Role transition: PASSIVE");
        try {
            activeComponents.stopAll();
        } catch (Exception e) {
            log.error("Error stopping active components on leadership loss", e);
        }
    }

    // ── Admin handlers ─────────────────────────────────────────────────────

    private HealthCheck currentHealth() {
        HaRole role = leaderElector == null ? HaRole.UNKNOWN : leaderElector.currentRole();
        DaemonPhase phase;
        long hdfsTxId = -1, hmsEventId = -1;
        try {
            phase = stateStore.readPhase();
            Watermarks w = stateStore.readWatermarks();
            hdfsTxId = w.getLastHdfsTxId();
            hmsEventId = w.getLastHmsEventId();
        } catch (Exception e) {
            phase = DaemonPhase.STARTING;
        }
        boolean zkConnected = curator != null
                           && curator.getState() == CuratorFrameworkState.STARTED
                           && curator.getZookeeperClient().isConnected();
        long uptime = System.currentTimeMillis() - startTimeMs;
        return new HealthCheck(role, phase, zkConnected, hdfsTxId, hmsEventId, uptime);
    }

    private void handleResign() throws Exception {
        if (leaderElector == null || !leaderElector.isLeader()) {
            log.info("Resign requested but not leader — no-op");
            return;
        }
        log.info("Operator-triggered resignation starting");
        // In Drops 2+: add a bounded drain of in-flight events here.
        leaderElector.resign();
    }

    // ── Shutdown ───────────────────────────────────────────────────────────

    @Override
    public void close() {
        if (!running.compareAndSet(true, false)) return;

        log.info("Artio DR daemon shutting down");

        try {
            if (stateStore != null) {
                stateStore.writePhase(DaemonPhase.STOPPING);
            }
        } catch (Exception e) {
            log.warn("Failed to write STOPPING phase", e);
        }

        if (activeComponents != null) {
            try { activeComponents.stopAll(); }
            catch (Exception e) { log.warn("Error stopping active components", e); }
        }
        if (metricsServer != null) metricsServer.close();
        if (kerberosLogin != null) kerberosLogin.close();
        if (config.getVaultClient() != null) config.getVaultClient().close();
        if (metrics       != null) metrics.stopPolling();
        if (adminServer   != null) adminServer.close();
        if (leaderElector != null) leaderElector.close();
        if (stateStore    != null) stateStore.close();
        if (curator       != null) curator.close();

        log.info("Artio DR daemon stopped cleanly");
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "unknown-host-" + System.currentTimeMillis();
        }
    }

    /**
     * Builds the {@link com.xogtatech.artio.dr.catchup.EditLogByteSource}
     * selected by the operator's config. {@link com.xogtatech.artio.dr.catchup.CatchupConfig.EditLogSourceKind#STANDBY_NN_DIR}
     * (default) reads {@code edits_NNN-MMM} files from the standby NN's
     * {@code current/} directory; {@link com.xogtatech.artio.dr.catchup.CatchupConfig.EditLogSourceKind#JN_RPC}
     * uses {@code QJournalProtocol} RPC to talk to JournalNodes directly
     * (advanced opt-in; see the class JavaDoc on {@code JnRpcEditLogSource}).
     *
     * <p>If neither a standby path nor JN addresses are configured, returns a
     * no-op byte source that always reports empty. This lets the daemon boot
     * without catch-up configured — {@code EditLogReplayStrategy} will escalate
     * to DistCp rescue if the watermark gap demands catch-up; if the operator
     * also hasn't enabled DistCp, the escalation itself surfaces a clear
     * error with actionable configuration guidance.
     */
    private com.xogtatech.artio.dr.catchup.EditLogByteSource buildEditLogByteSource(
            com.xogtatech.artio.dr.catchup.CatchupConfig catchupConfig) throws Exception {
        switch (catchupConfig.editLogSource) {
            case STANDBY_NN_DIR: {
                if (catchupConfig.standbyNameNodeEditsDir == null
                        || catchupConfig.standbyNameNodeEditsDir.isEmpty()) {
                    log.warn("catchup.editLog.source=STANDBY_NN_DIR but no standby edits dir " +
                             "configured. Using no-op edit log source; replay will escalate to " +
                             "DistCp if a gap is detected.");
                    return noopByteSource();
                }
                return new com.xogtatech.artio.dr.catchup.StandbyNnEditLogSource(
                        java.net.URI.create(catchupConfig.standbyNameNodeEditsDir));
            }
            case JN_RPC: {
                if (catchupConfig.journalNodeRpcAddresses.isEmpty()) {
                    log.warn("catchup.editLog.source=JN_RPC but no JN addresses configured. " +
                             "Using no-op edit log source; replay will escalate to DistCp if " +
                             "a gap is detected.");
                    return noopByteSource();
                }
                String nameservice = config.getPrimaryNameNodeUri();
                String jid = extractJournalIdFromNnUri(nameservice);
                com.xogtatech.artio.dr.catchup.JnRpcEditLogSource jnSource =
                        new com.xogtatech.artio.dr.catchup.JnRpcEditLogSource(
                                catchupConfig.journalNodeRpcAddresses, jid);
                jnSource.setStorageInfo(catchupConfig.jnStorageInfo);
                return jnSource;
            }
            default:
                throw new IllegalStateException(
                        "Unsupported editLogSource: " + catchupConfig.editLogSource);
        }
    }

    private static com.xogtatech.artio.dr.catchup.EditLogByteSource noopByteSource() {
        return new com.xogtatech.artio.dr.catchup.EditLogByteSource() {
            @Override public java.util.List<Segment> manifest(long fromTxId) {
                return java.util.List.of();
            }
            @Override public java.util.List<com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord>
                    fetchAndParse(Segment segment) {
                return java.util.List.of();
            }
        };
    }

    private static String extractJournalIdFromNnUri(String nnUri) {
        // hdfs://{nsid}/... or hdfs://{host}:{port}/
        // If the authority has no ':' it's a nameservice id; otherwise fallback.
        try {
            java.net.URI u = java.net.URI.create(nnUri);
            String authority = u.getAuthority();
            if (authority != null && !authority.contains(":")) return authority;
        } catch (Exception ignored) {}
        return "cluster";
    }

    /**
     * Build the metadata sink (or composite of sinks) from operator config.
     * Uses the specs parsed from the YAML {@code sinks:} list. Returns
     * {@code null} if no metadata sinks are declared — the dispatcher is
     * null-tolerant and will skip metadata replay entirely in that case.
     *
     * <p>Override in a subclass to inject a custom {@link com.xogtatech.artio.dr.sink.MetadataSink}
     * (for example, plugging in a real {@code GlueReplayer} with AWS SDK
     * credentials that the factory doesn't know how to build).
     */
    protected com.xogtatech.artio.dr.sink.MetadataSink buildMetadataSink() {
        java.util.List<com.xogtatech.artio.dr.sink.MetadataSinkFactory.SinkSpec> specs =
                config.getMetadataSinkSpecs();
        if (specs == null || specs.isEmpty()) {
            log.info("No metadata sinks configured in YAML — metadata replay disabled");
            return null;
        }
        try {
            com.xogtatech.artio.dr.sink.MetadataSink sink =
                    com.xogtatech.artio.dr.sink.MetadataSinkFactory.buildComposite(specs);
            log.info("Built metadata sink from {} spec(s): {}", specs.size(), sink.name());
            return sink;
        } catch (Exception e) {
            throw new IllegalStateException(
                    "Failed to build metadata sink from YAML specs. " +
                    "Verify each `metadata:` block in `sinks:` has a valid `kind:` " +
                    "and the per-kind required options.", e);
        }
    }
}
