/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.delay;

import com.xogtatech.artio.dr.common.CorrelatedEvent;

import java.util.List;

/**
 * Consumer of fully-matured, txId-ordered event groups leaving the delay buffer.
 *
 * <p>Implementations:
 * <ul>
 *     <li>{@code TaskWriter}  — translates events to {@link com.xogtatech.artio.dr.common.CopyTask}
 *         and writes a task file to the HDFS queue directory (Drop 3)
 *     <li>Tests — recording emitters for assertion
 * </ul>
 *
 * <p>Contract:
 * <ul>
 *     <li>All events in {@code events} share the same {@code canonicalPath}
 *     <li>Events are in strict ascending txId order
 *     <li>The list may contain any mix of {@link CorrelatedEvent.Form} values
 *     <li>The emitter must process the group atomically — either all events in
 *         the group are visible downstream, or none are. The task file writer
 *         satisfies this via HDFS atomic rename from a staging directory.
 * </ul>
 */
@FunctionalInterface
public interface PathGroupEmitter {

    /**
     * Emit a group of matured events for a single canonical path.
     *
     * @param canonicalPath the shared canonical path (e.g. "sales.orders/dt=2026-04-16")
     * @param events        the events in strict txId order; never empty
     */
    void emit(String canonicalPath, List<CorrelatedEvent> events) throws Exception;
}
