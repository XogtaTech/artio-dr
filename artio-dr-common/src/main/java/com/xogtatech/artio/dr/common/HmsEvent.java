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
 * Normalized Hive Metastore Notification Log event.
 *
 * <p>Captures the metadata-side mutation that accompanies (or stands alone without)
 * an HDFS file-level mutation. The raw {@code messageBody} is the JSON payload as
 * delivered by HMS; downstream components parse it only as needed (path rewriting,
 * partition-spec extraction).
 *
 * <p>ACID detection uses {@code messageBody} rather than this envelope — whether a
 * CREATE_TABLE event is for a transactional table is buried inside the payload.
 */
public final class HmsEvent {

    public enum Type {
        CREATE_DATABASE, DROP_DATABASE,
        CREATE_TABLE,    ALTER_TABLE,    DROP_TABLE,
        ADD_PARTITION,   ALTER_PARTITION, DROP_PARTITION,
        INSERT,          // data-write event (Hive 3+), treated as informational
        OTHER            // anything we don't model explicitly; preserved, not ignored
    }

    private final long    eventId;
    private final Type    type;
    private final String  database;
    private final String  table;
    private final String  partitionSpec;   // stringified, e.g. "dt=2026-04-10/region=US"
    private final String  messageBody;     // raw JSON payload from HMS
    private final Instant timestamp;

    @JsonCreator
    public HmsEvent(
            @JsonProperty("eventId")       long eventId,
            @JsonProperty("type")          Type type,
            @JsonProperty("database")      String database,
            @JsonProperty("table")         String table,
            @JsonProperty("partitionSpec") String partitionSpec,
            @JsonProperty("messageBody")   String messageBody,
            @JsonProperty("timestamp")     Instant timestamp) {
        this.eventId       = eventId;
        this.type          = Objects.requireNonNull(type, "type");
        this.database      = database;
        this.table         = table;
        this.partitionSpec = partitionSpec;
        this.messageBody   = messageBody;
        this.timestamp     = timestamp == null ? Instant.now() : timestamp;
    }

    public long    getEventId()       { return eventId; }
    public Type    getType()          { return type; }
    public String  getDatabase()      { return database; }
    public String  getTable()         { return table; }
    public String  getPartitionSpec() { return partitionSpec; }
    public String  getMessageBody()   { return messageBody; }
    public Instant getTimestamp()     { return timestamp; }

    /** Correlation key for pairing with HDFS events. Null for database-level events. */
    public String correlationKey() {
        if (database == null || table == null) return null;
        return partitionSpec == null
                ? database + "." + table
                : database + "." + table + "/" + partitionSpec;
    }

    @Override
    public String toString() {
        return "HmsEvent{id=" + eventId + ", type=" + type
             + ", " + database + "." + table
             + (partitionSpec != null ? "/" + partitionSpec : "") + "}";
    }
}
