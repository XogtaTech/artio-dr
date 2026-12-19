// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.xogtatech.artio.dr.hms.NotificationBodies;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.thrift.TBase;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.protocol.TJSONProtocol;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Reads the bodies of Hive metastore notifications: the JSON that
 * {@code DbNotificationListener} writes through Hive 3.1's
 * {@code JSONMessageFactory} and Hive 4's {@code JSONMessageEncoder} and
 * {@code GzipJSONMessageEncoder}.
 *
 * <p>The envelope is read with Jackson 2, and the embedded metastore objects
 * are decoded exactly as Hive does: each {@code *Json} field is a Thrift
 * {@code TJSONProtocol} string, read with {@link TDeserializer}. Unknown
 * envelope fields (Hive 4 adds several) are ignored, as Hive's mapper does,
 * and partition specs keep their JSON key order. A gzip body is inflated
 * first ({@link NotificationBodies}).
 *
 * <p>{@code HiveNotificationMessagesTest} checks it against bodies produced by
 * Hive 3.1.3's {@code JSONMessageFactory} and by Hive 4.1.0's two encoders.
 */
final class HiveNotificationMessages {

    private static final ObjectMapper MAPPER = new ObjectMapper()
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private static final TypeReference<List<LinkedHashMap<String, String>>> PARTITION_SPECS =
            new TypeReference<>() {};

    private HiveNotificationMessages() {}

    /** A table named by an event. */
    record TableRef(String db, String table) {}

    /** ALTER_TABLE: the table as it is after the change. */
    record AlterTable(String db, String table, Table after) {}

    /** ADD_PARTITION: the partitions added. */
    record AddPartitions(String db, String table, List<Partition> partitions) {}

    /** ALTER_PARTITION: the partition as it is after the change. */
    record AlterPartition(String db, String table, Partition after) {}

    /** DROP_PARTITION: one key-to-value map per partition, in the event's key order. */
    record DropPartitions(String db, String table, List<Map<String, String>> partitions) {}

    static Database createDatabase(String body) {
        return thrift(envelope(body, "CREATE_DATABASE"), "dbJson", Database::new);
    }

    /** The name of the database dropped. */
    static String dropDatabase(String body) {
        return text(envelope(body, "DROP_DATABASE"), "db");
    }

    static Table createTable(String body) {
        return thrift(envelope(body, "CREATE_TABLE"), "tableObjJson", Table::new);
    }

    static AlterTable alterTable(String body) {
        JsonNode n = envelope(body, "ALTER_TABLE");
        return new AlterTable(text(n, "db"), text(n, "table"),
                thrift(n, "tableObjAfterJson", Table::new));
    }

    static TableRef dropTable(String body) {
        JsonNode n = envelope(body, "DROP_TABLE");
        return new TableRef(text(n, "db"), text(n, "table"));
    }

    static AddPartitions addPartition(String body) {
        JsonNode n = envelope(body, "ADD_PARTITION");
        JsonNode list = n.get("partitionListJson");
        if (list == null || !list.isArray()) {
            throw new IllegalArgumentException("ADD_PARTITION message has no partitionListJson array");
        }
        List<Partition> parts = new ArrayList<>(list.size());
        for (JsonNode p : list) {
            if (!p.isTextual()) {
                throw new IllegalArgumentException("ADD_PARTITION partitionListJson holds a non-string entry");
            }
            parts.add(decode(p.asText(), Partition::new, "ADD_PARTITION partitionListJson"));
        }
        return new AddPartitions(text(n, "db"), text(n, "table"), parts);
    }

    static AlterPartition alterPartition(String body) {
        JsonNode n = envelope(body, "ALTER_PARTITION");
        return new AlterPartition(text(n, "db"), text(n, "table"),
                thrift(n, "partitionObjAfterJson", Partition::new));
    }

    static DropPartitions dropPartition(String body) {
        JsonNode n = envelope(body, "DROP_PARTITION");
        JsonNode specs = n.get("partitions");
        List<Map<String, String>> out = new ArrayList<>();
        if (specs != null && !specs.isNull()) {
            try {
                out.addAll(MAPPER.convertValue(specs, PARTITION_SPECS));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("DROP_PARTITION partitions is not a list of key-value maps", e);
            }
        }
        return new DropPartitions(text(n, "db"), text(n, "table"), out);
    }

    // ── helpers ───────────────────────────────────────────────────────────

    private static JsonNode envelope(String body, String kind) {
        if (body == null) {
            throw new IllegalArgumentException("Could not read " + kind + " message: no body");
        }
        JsonNode n;
        try {
            n = MAPPER.readTree(NotificationBodies.json(null, body));
        } catch (Exception e) {
            throw new IllegalArgumentException("Could not read " + kind + " message", e);
        }
        if (n == null || !n.isObject()) {
            throw new IllegalArgumentException("Could not read " + kind + " message: not a JSON object");
        }
        return n;
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n.get(field);
        return v == null || v.isNull() ? null : v.asText();
    }

    private static <T extends TBase<?, ?>> T thrift(JsonNode n, String field, Supplier<T> type) {
        String json = text(n, field);
        if (json == null) {
            throw new IllegalArgumentException("Message has no " + field);
        }
        return decode(json, type, field);
    }

    private static <T extends TBase<?, ?>> T decode(String json, Supplier<T> type, String what) {
        T obj = type.get();
        try {
            new TDeserializer(new TJSONProtocol.Factory())
                    .deserialize(obj, json.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            throw new IllegalArgumentException("Could not decode " + what, e);
        }
        return obj;
    }
}
