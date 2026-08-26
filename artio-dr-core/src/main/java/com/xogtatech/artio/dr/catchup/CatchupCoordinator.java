/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;

/**
 * Decides which catch-up path to run and orchestrates the phase chain.
 *
 * <p>Called once at daemon startup, before the live event sources start. The
 * coordinator:
 * <ol>
 *     <li>Reads the persisted watermark
 *     <li>Decides the initial strategy based on watermark presence and
 *         edit-log-source availability
 *     <li>Runs the chosen strategy, then honors the returned
 *         {@link CatchupStrategy.Result#next} field to chain into the next
 *         strategy (e.g. FSImage seed always chains into edit log replay)
 *     <li>Persists {@link DaemonPhase} transitions so a failover picks up
 *         in the correct phase
 *     <li>Returns when the chain reaches {@link CatchupStrategy.Result.NextPhase#DONE}
 * </ol>
 *
 * <p><b>Decision tree:</b>
 * <pre>
 *   Watermarks.isInitialized() == false
 *     → SEEDING (fsimage)
 *       → CATCHING_UP_EDIT_LOG (bridge fsimage txId → current)
 *         → LIVE
 *
 *   Watermarks.isInitialized() == true
 *     → CATCHING_UP_EDIT_LOG
 *       if segments available covering gap:
 *         → LIVE
 *       else (retention exhausted):
 *         → CATCHING_UP_DISTCP
 *           → CATCHING_UP_EDIT_LOG (post-DistCp anchor)
 *             → LIVE
 * </pre>
 */
public final class CatchupCoordinator {

    private static final Logger log = LoggerFactory.getLogger(CatchupCoordinator.class);

    private final StateStore              stateStore;
    private final CatchupEventEmitter     emitter;
    private final CatchupStrategy         seedingStrategy;
    private final CatchupStrategy         editLogReplayStrategy;
    private final CatchupStrategy         distCpRescueStrategy;
    private final com.xogtatech.artio.dr.metrics.ArtioDrMetrics metrics;   // null-tolerant

    public CatchupCoordinator(StateStore           stateStore,
                               CatchupEventEmitter  emitter,
                               CatchupStrategy      seedingStrategy,
                               CatchupStrategy      editLogReplayStrategy,
                               CatchupStrategy      distCpRescueStrategy) {
        this(stateStore, emitter, seedingStrategy, editLogReplayStrategy, distCpRescueStrategy, null);
    }

    public CatchupCoordinator(StateStore           stateStore,
                               CatchupEventEmitter  emitter,
                               CatchupStrategy      seedingStrategy,
                               CatchupStrategy      editLogReplayStrategy,
                               CatchupStrategy      distCpRescueStrategy,
                               com.xogtatech.artio.dr.metrics.ArtioDrMetrics metrics) {
        this.stateStore             = Objects.requireNonNull(stateStore);
        this.emitter                = Objects.requireNonNull(emitter);
        this.seedingStrategy        = Objects.requireNonNull(seedingStrategy);
        this.editLogReplayStrategy  = Objects.requireNonNull(editLogReplayStrategy);
        this.distCpRescueStrategy   = Objects.requireNonNull(distCpRescueStrategy);
        this.metrics                = metrics;
    }

    /**
     * Run the catch-up chain to completion. Returns the final watermark txId.
     *
     * <p>Throws if any strategy fails — the daemon startup aborts; operator
     * intervention is expected. Watermark state persisted during partial
     * progress is valid to resume from on next startup.
     */
    public long runToLive() throws Exception {
        Watermarks start = stateStore.readWatermarks();
        log.info("CatchupCoordinator starting. Initial watermark: {}", start);

        DaemonPhase persistedPhase = stateStore.readPhase();

        // Resume in the same phase we were in at last shutdown, if any.
        // Clean start: STARTING → whichever catchup phase is appropriate.
        CatchupStrategy.Result.NextPhase nextPhase = determineInitialPhase(start, persistedPhase);

        // determineInitialPhase may have run FSImage seeding inline, which
        // persists an advanced watermark. Re-read it: starting the first
        // strategy from the stale pre-seed watermark would make edit-log
        // replay re-serve everything seeding just emitted, or — when the
        // pre-seed watermark is UNINITIALIZED — look for segments that no
        // source can cover and escalate straight to DistCp rescue.
        Watermarks current = stateStore.readWatermarks();

        while (nextPhase != CatchupStrategy.Result.NextPhase.DONE) {
            CatchupStrategy.Result result;

            switch (nextPhase) {
                case EDIT_LOG_REPLAY: {
                    transitionPhase(DaemonPhase.CATCHING_UP_EDIT_LOG);
                    result = runInstrumented(editLogReplayStrategy, current);
                    break;
                }
                case DISTCP_RESCUE: {
                    transitionPhase(DaemonPhase.CATCHING_UP_DISTCP);
                    result = runInstrumented(distCpRescueStrategy, current);
                    break;
                }
                default:
                    throw new IllegalStateException("Unexpected phase: " + nextPhase);
            }

            current = stateStore.readWatermarks();
            log.info("Strategy completed: watermark advanced to txId={}, next phase={}",
                     result.advancedToTxId, result.next);
            nextPhase = result.next;
        }

        transitionPhase(DaemonPhase.LIVE);
        log.info("Catch-up chain complete. Final watermark txId={}. Phase=LIVE.",
                 current.getLastHdfsTxId());
        return current.getLastHdfsTxId();
    }

    // ── Phase decision ──────────────────────────────────────────────────────

    private CatchupStrategy.Result.NextPhase determineInitialPhase(
            Watermarks start, DaemonPhase persistedPhase) throws Exception {

        // Honor a persisted phase if we were mid-catchup at last shutdown —
        // the strategy itself will pick up from the watermark we left.
        if (persistedPhase == DaemonPhase.SEEDING) {
            log.info("Resuming at SEEDING phase (previous daemon was mid-seed)");
            runSeedingInline(start);
            return CatchupStrategy.Result.NextPhase.EDIT_LOG_REPLAY;
        }
        if (persistedPhase == DaemonPhase.CATCHING_UP_DISTCP) {
            log.info("Resuming at CATCHING_UP_DISTCP (previous daemon was mid-rescue)");
            return CatchupStrategy.Result.NextPhase.DISTCP_RESCUE;
        }

        // Seeding is an HDFS-side decision, so test the HDFS watermark rather
        // than Watermarks.isInitialized() — that is an AND over both streams
        // and would re-seed the whole namespace on every restart whenever the
        // HMS watermark is unset (HMS unreachable, or no HMS deployed at all).
        if (start.getLastHdfsTxId() == Watermarks.UNINITIALIZED) {
            log.info("No HDFS watermark persisted — entering SEEDING phase");
            runSeedingInline(start);
            return CatchupStrategy.Result.NextPhase.EDIT_LOG_REPLAY;
        }

        log.info("Watermark persisted (txId={}) — entering CATCHING_UP_EDIT_LOG phase",
                 start.getLastHdfsTxId());
        return CatchupStrategy.Result.NextPhase.EDIT_LOG_REPLAY;
    }

    private void runSeedingInline(Watermarks start) throws Exception {
        transitionPhase(DaemonPhase.SEEDING);
        CatchupStrategy.Result r = runInstrumented(seedingStrategy, start);
        if (r.next != CatchupStrategy.Result.NextPhase.EDIT_LOG_REPLAY) {
            // FSImage seeding must ALWAYS chain into edit log replay — the
            // fsimage lands the watermark at fsimageTxId, which is older than
            // "now" by however long since the last checkpoint. Replay bridges.
            throw new IllegalStateException(
                    "FSImage seeding returned unexpected next phase: " + r.next);
        }
        // Invariant check: seeding must have advanced the watermark past its
        // starting point. Without this, the subsequent edit-log replay would
        // read the same pre-seed watermark and effectively skip everything
        // seeding just emitted.
        // Check the HDFS watermark specifically, not Watermarks.isInitialized():
        // that is an AND over both streams, and FSImage seeding only ever
        // advances the HDFS side. Requiring it here would fail every seed on a
        // cluster whose HMS watermark is still unset — which is precisely the
        // state a first-ever seed runs in.
        Watermarks after = stateStore.readWatermarks();
        if (after.getLastHdfsTxId() == Watermarks.UNINITIALIZED
                || after.getLastHdfsTxId() <= start.getLastHdfsTxId()) {
            throw new IllegalStateException(
                    "FSImage seeding completed but did not advance the watermark. " +
                    "Seeding started at txId=" + start.getLastHdfsTxId() +
                    ", current watermark=" + after.getLastHdfsTxId() +
                    ". Seeding strategies MUST persist an advanced watermark before returning.");
        }
    }

    /**
     * Run a strategy with optional metric timing/outcome labels. Falls back
     * to a plain call when metrics is null (tests typically don't wire them).
     */
    private CatchupStrategy.Result runInstrumented(CatchupStrategy strategy, Watermarks start) throws Exception {
        String label = strategy.name();
        long startNanos = System.nanoTime();
        CatchupStrategy.Result result = null;
        String outcome = "ERROR";
        try {
            result = strategy.execute(start, emitter);
            outcome = result.next.name();
            return result;
        } finally {
            if (metrics != null) {
                double seconds = (System.nanoTime() - startNanos) / 1_000_000_000.0;
                metrics.catchupStrategyDurationSeconds.labels(label).observe(seconds);
                metrics.catchupStrategyInvocations.labels(label, outcome).inc();
            }
        }
    }

    private void transitionPhase(DaemonPhase phase) throws Exception {
        stateStore.writePhase(phase);
        log.info("DaemonPhase → {}", phase);
    }
}
