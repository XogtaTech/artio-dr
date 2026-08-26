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
import com.xogtatech.artio.dr.daemon.ActiveComponent;

import java.util.function.Consumer;

/**
 * Abstraction over an HDFS mutation event source.
 *
 * <p>Two implementations are provided:
 * <ul>
 *     <li>{@code EditLogEventSource} — reads directly from QJM JournalNodes.
 *         The default and recommended source for production. Higher throughput,
 *         no NameNode RPC load, stable field set (txId, opcode, path) that has
 *         not changed across Hadoop versions.
 *     <li>{@code InotifyEventSource} — uses HDFS Inotify API via the NameNode.
 *         Fallback for clusters without QJM HA (dev, small deployments).
 *         Lower throughput ceiling (~10-20k events/sec per consumer).
 * </ul>
 *
 * <p>Implementations are {@link ActiveComponent}s — they start when the daemon
 * becomes ACTIVE and stop on leadership loss. Events are pushed to a consumer
 * supplied at construction time (typically the {@code EventCorrelator}).
 *
 * <p>Implementations MUST:
 * <ul>
 *     <li>Read and honour the {@code lastHdfsTxId} watermark from the state store on start
 *     <li>Checkpoint advanced watermarks at configurable intervals
 *     <li>Translate source-specific events into the normalized {@link HdfsEvent} form
 *     <li>Signal a catch-up trigger when the requested txId has aged out of source retention
 * </ul>
 */
public interface EventSource extends ActiveComponent {

    /** Callback fired when the source determines catch-up is required. */
    @FunctionalInterface
    interface CatchUpTrigger {
        /**
         * @param requestedTxId the txId the source was resuming from
         * @param currentTxId   the source's current position (or -1 if unknown)
         */
        void trigger(long requestedTxId, long currentTxId);
    }

    /**
     * Discriminator for which implementation is active. Used for metrics labels
     * and operator visibility.
     */
    enum Kind { EDIT_LOG, INOTIFY }

    Kind kind();

    /** Returns {@code true} if the source is currently connected and consuming. */
    boolean isHealthy();
}
