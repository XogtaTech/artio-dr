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

import java.time.Instant;
import java.util.Objects;

/**
 * Envelope emitted by the event correlator, grouping related HDFS and HMS events.
 *
 * <p>Three forms:
 * <ul>
 *     <li>{@code HDFS_ONLY}    — HDFS event with no matching HMS event (external tables, HMS lag)
 *     <li>{@code HMS_ONLY}     — HMS event with no matching HDFS event (schema change, property update)
 *     <li>{@code CORRELATED}   — both streams produced events for the same logical mutation
 * </ul>
 *
 * <p>The correlation window is configurable (default 5 seconds). An event remains
 * in the correlator's pending map until either a partner arrives or the window
 * expires. All three forms are forwarded downstream — no event is ever dropped.
 */
public final class CorrelatedEvent {

    public enum Form { HDFS_ONLY, HMS_ONLY, CORRELATED }

    private final Form      form;
    private final HdfsEvent hdfsEvent;    // null when form == HMS_ONLY
    private final HmsEvent  hmsEvent;     // null when form == HDFS_ONLY
    private final Instant   emittedAt;

    private CorrelatedEvent(Form form, HdfsEvent h, HmsEvent m) {
        this.form      = Objects.requireNonNull(form, "form");
        this.hdfsEvent = h;
        this.hmsEvent  = m;
        this.emittedAt = Instant.now();
    }

    public static CorrelatedEvent hdfsOnly(HdfsEvent e) {
        return new CorrelatedEvent(Form.HDFS_ONLY, Objects.requireNonNull(e), null);
    }

    public static CorrelatedEvent hmsOnly(HmsEvent e) {
        return new CorrelatedEvent(Form.HMS_ONLY, null, Objects.requireNonNull(e));
    }

    public static CorrelatedEvent correlated(HdfsEvent h, HmsEvent m) {
        return new CorrelatedEvent(Form.CORRELATED,
                Objects.requireNonNull(h), Objects.requireNonNull(m));
    }

    public Form      getForm()      { return form; }
    public HdfsEvent getHdfsEvent() { return hdfsEvent; }
    public HmsEvent  getHmsEvent()  { return hmsEvent; }
    public Instant   getEmittedAt() { return emittedAt; }

    /** Transaction ID used for ordering. HMS_ONLY events use HMS eventId as proxy. */
    public long orderingTxId() {
        return switch (form) {
            case HDFS_ONLY, CORRELATED -> hdfsEvent.getTxId();
            case HMS_ONLY              -> hmsEvent.getEventId();
        };
    }

    @Override
    public String toString() {
        return "CorrelatedEvent{" + form + ", hdfs=" + hdfsEvent + ", hms=" + hmsEvent + '}';
    }
}
