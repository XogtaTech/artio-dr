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

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.time.Instant;
import java.util.Objects;

/**
 * Stream watermarks checkpointed to the state store.
 *
 * <p>Two independent watermarks are tracked:
 * <ul>
 *     <li>{@code lastHdfsTxId} — last HDFS Inotify transaction ID processed end-to-end
 *     <li>{@code lastHmsEventId} — last HMS Notification Log event ID processed
 * </ul>
 *
 * <p>On daemon start (or failover), both streams resume from these watermarks. A
 * watermark of {@code -1} means the stream has never been checkpointed — triggers
 * catch-up mode.
 *
 * <p>Watermarks are persisted to ZooKeeper at a configurable interval (typically
 * every 100 events for HDFS, every poll cycle for HMS). See
 * {@code DaemonConfig#getCheckpointIntervalEvents()}.
 */
public final class Watermarks {

    public static final long UNINITIALIZED = -1L;

    private final long lastHdfsTxId;
    private final long lastHmsEventId;
    private final Instant updatedAt;

    @JsonCreator
    public Watermarks(
            @JsonProperty("lastHdfsTxId")   long lastHdfsTxId,
            @JsonProperty("lastHmsEventId") long lastHmsEventId,
            @JsonProperty("updatedAt")      Instant updatedAt) {
        this.lastHdfsTxId   = lastHdfsTxId;
        this.lastHmsEventId = lastHmsEventId;
        this.updatedAt      = updatedAt != null ? updatedAt : Instant.EPOCH;
    }

    public static Watermarks uninitialized() {
        return new Watermarks(UNINITIALIZED, UNINITIALIZED, Instant.EPOCH);
    }

    public long getLastHdfsTxId()       { return lastHdfsTxId; }
    public long getLastHmsEventId()     { return lastHmsEventId; }
    public Instant getUpdatedAt()       { return updatedAt; }

    /**
     * Derived — NOT serialized. Jackson would otherwise emit an "initialized"
     * field on write and then reject it on read (breaking the ZK round-trip
     * and the Go daemon's 3-field JSON contract).
     */
    @com.fasterxml.jackson.annotation.JsonIgnore
    public boolean isInitialized() {
        return lastHdfsTxId != UNINITIALIZED && lastHmsEventId != UNINITIALIZED;
    }

    public Watermarks withHdfsTxId(long newTxId) {
        return new Watermarks(newTxId, this.lastHmsEventId, Instant.now());
    }

    public Watermarks withHmsEventId(long newEventId) {
        return new Watermarks(this.lastHdfsTxId, newEventId, Instant.now());
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof Watermarks w)) return false;
        return lastHdfsTxId == w.lastHdfsTxId
            && lastHmsEventId == w.lastHmsEventId
            && Objects.equals(updatedAt, w.updatedAt);
    }

    @Override
    public int hashCode() {
        return Objects.hash(lastHdfsTxId, lastHmsEventId, updatedAt);
    }

    @Override
    public String toString() {
        return "Watermarks{hdfsTxId=" + lastHdfsTxId
            + ", hmsEventId=" + lastHmsEventId
            + ", updatedAt=" + updatedAt + '}';
    }
}
