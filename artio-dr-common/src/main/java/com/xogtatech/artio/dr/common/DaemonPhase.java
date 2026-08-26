/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.common;

/**
 * Phases of the Artio DR daemon's operational state machine.
 *
 * <p>The daemon transitions through these phases during catch-up and normal operation:
 *
 * <pre>
 *   STARTING
 *        │
 *        ├──  (no prior watermark) ──▶ SEEDING ──▶ CATCHING_UP_EDIT_LOG ──▶ LIVE
 *        │
 *        ├──  (watermark fits in edit-log retention) ──▶ CATCHING_UP_EDIT_LOG ──▶ LIVE
 *        │
 *        ├──  (watermark exceeds retention) ──▶ CATCHING_UP_DISTCP ──▶ LIVE
 *        │
 *        └──  (no gap) ──▶ LIVE
 *
 *   LIVE ──▶ STOPPING
 * </pre>
 *
 * <p>The three catch-up phases feed the same {@code SparkCopyDispatcher} that
 * the steady-state path uses. They differ only in how they source events:
 *
 * <ul>
 *     <li><b>SEEDING</b> — FSImage is converted to a flat inode listing, filtered,
 *         and every live file becomes a synthetic CLOSE event. Runs on initial
 *         deployment before any watermark exists. Always chains into
 *         CATCHING_UP_EDIT_LOG to bridge fsimage txId to current.
 *
 *     <li><b>CATCHING_UP_EDIT_LOG</b> — Finalized edit log segments are fetched
 *         (from the Standby NameNode's directory by default, or via JournalNode
 *         RPC as an advanced opt-in) and parsed. Each namespace op becomes a
 *         synthetic event. Watermark advances as segments complete.
 *
 *     <li><b>CATCHING_UP_DISTCP</b> — Last-resort rescue when the watermark has
 *         aged out of edit log retention. Shells out to {@code hadoop distcp
 *         -update} to reconcile the namespace, then resumes live replication
 *         from the current txId.
 * </ul>
 *
 * <p>Phase transitions are persisted in the state store so a failover to the
 * passive node resumes in the correct phase.
 */
public enum DaemonPhase {

    /** Daemon has started; leader election pending, streams not yet connected. */
    STARTING,

    /** Initial deployment: FSImage parse + full-namespace seed copy in progress. */
    SEEDING,

    /** Edit log segments being fetched, parsed, and replayed through the dispatcher. */
    CATCHING_UP_EDIT_LOG,

    /** DistCp rescue in progress; edit log retention was exceeded. */
    CATCHING_UP_DISTCP,

    /** Steady-state operation. Events flow from sources to delay buffer to dispatcher. */
    LIVE,

    /** Graceful shutdown in progress. */
    STOPPING
}
