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

import com.xogtatech.artio.dr.common.Watermarks;

/**
 * A single catch-up strategy — one of FSImage seeding, edit log replay, or DistCp rescue.
 *
 * <p>Strategies are selected by the {@link CatchupCoordinator} based on the
 * current watermark and cluster state. Each strategy is self-contained: it
 * knows how to advance the daemon's watermark from its starting point to some
 * target txId, using whatever mechanism it owns.
 *
 * <p>Strategies feed events directly into the
 * {@link com.xogtatech.artio.dr.dispatch.SparkCopyDispatcher} via a provided
 * {@link CatchupEventEmitter}, bypassing the {@code DelayBuffer} entirely —
 * catch-up events are already ordered by txId at source, so the buffer's
 * reordering protection is not needed.
 *
 * <p><b>Resumability:</b> strategies must be crash-tolerant. The
 * {@link Watermarks} is updated as progress is made, so a restart mid-catch-up
 * picks up from the last persisted txId rather than restarting. Implementations
 * should persist watermark progress frequently (at segment boundaries for edit
 * log replay, at batch boundaries for seeding).
 */
public interface CatchupStrategy {

    /** Human-readable name, used in logs and metrics labels. */
    String name();

    /**
     * Execute the strategy.
     *
     * <p>Precondition: the emitter is running and ready to accept events.
     *
     * <p>Postcondition on success: the watermark passed in via {@code start}
     * has been advanced to the strategy's target txId, and the returned result
     * indicates what phase (if any) should run next.
     *
     * <p>Postcondition on failure: the exception propagates; the coordinator
     * transitions the daemon into a failed state and waits for operator
     * intervention. Watermark is left in a consistent state — any partial
     * progress that was persisted is valid to resume from.
     */
    Result execute(Watermarks start, CatchupEventEmitter emitter) throws Exception;

    /**
     * Outcome of a single strategy execution.
     *
     * <p>A strategy can indicate that another catch-up phase should run next.
     * For example, {@code FSImageSeedingStrategy} always returns
     * {@code Result.needsEditLogReplay(fsImageTxId)} on success because an
     * fsimage-based seed lands the watermark at the fsimage's txId, which is
     * older than "now" — edit log replay bridges the remaining gap.
     */
    final class Result {
        public enum NextPhase { DONE, EDIT_LOG_REPLAY, DISTCP_RESCUE }

        public final NextPhase next;
        public final long      advancedToTxId;

        private Result(NextPhase next, long advancedToTxId) {
            this.next = next;
            this.advancedToTxId = advancedToTxId;
        }

        public static Result done(long txId) {
            return new Result(NextPhase.DONE, txId);
        }
        public static Result needsEditLogReplay(long txId) {
            return new Result(NextPhase.EDIT_LOG_REPLAY, txId);
        }
        public static Result needsDistCpRescue(long txId) {
            return new Result(NextPhase.DISTCP_RESCUE, txId);
        }
    }
}
