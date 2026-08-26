/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.daemon;

/**
 * Marker interface for components that should run only on the ACTIVE daemon.
 *
 * <p>Examples (to be added in later drops):
 * <ul>
 *     <li>{@code HdfsEventStream}   (Drop 2)
 *     <li>{@code HmsEventStream}    (Drop 2)
 *     <li>{@code EventCorrelator}   (Drop 2)
 *     <li>{@code DelayBuffer}       (Drop 3)
 *     <li>{@code TaskWriter}        (Drop 3)
 *     <li>{@code SparkJobManager}   (Drop 4)
 *     <li>{@code CompletionReader}  (Drop 4)
 *     <li>{@code CatchUpCoordinator}(Drop 5)
 *     <li>{@code HmsReplicator}     (Drop 6)
 * </ul>
 *
 * <p>Components registered with {@code ActiveComponentSet} are started when this
 * daemon becomes ACTIVE and stopped when it loses leadership. They must be safe
 * to start/stop repeatedly across failovers within a single JVM lifetime.
 */
public interface ActiveComponent {

    /** Component name, used in startup ordering and log messages. */
    String name();

    /** Start the component. Called on ACTIVE transition. */
    void start() throws Exception;

    /** Stop the component. Called on leadership loss or daemon shutdown. Must be idempotent. */
    void stop() throws Exception;
}
