/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.xogtatech.artio.dr.common.CorrelatedEvent;
import com.xogtatech.artio.dr.common.HdfsEvent;
import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.common.JsonMapper;
import com.xogtatech.artio.dr.daemon.DaemonConfig;
import com.xogtatech.artio.dr.state.StateStore;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.protocol.TJSONProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.regex.Pattern;

/**
 * Keeps Hive ACID (transactional) tables out of the continuous streams.
 *
 * <p>A file-level copy cannot carry Hive's transaction state — open
 * transactions, write IDs, compaction — so a DR copy of a transactional table
 * can be inconsistent. {@code HmsBootstrapper} has always skipped them; this
 * does the same for everything after the bootstrap:
 * <ul>
 *     <li><b>Metadata stream.</b> An HMS event whose table object says
 *         {@code transactional=true} (full ACID or {@code insert_only}) marks
 *         the table excluded through {@link StateStore#markAcidExcluded}, and
 *         that event and every later one for the table are withheld. An
 *         {@code ALTER TABLE} that makes a table transactional excludes it from
 *         that event on.</li>
 *     <li><b>File stream.</b> A path under an excluded table's location, or
 *         inside a {@code base_}/{@code delta_}/{@code delete_delta_}
 *         directory only ACID tables write, is withheld.</li>
 * </ul>
 *
 * <p>Sits in front of the {@link EventCorrelator}, after the path filter, so
 * neither the correlator nor the metadata sinks ever see an ACID event. The
 * policy is {@link DaemonConfig.AcidAction#SKIP_AND_ALERT}: a WARN naming the
 * table once, the {@code artio_dr_acid_tables_excluded} gauge (from the state
 * store's count) and {@code artio_dr_acid_skipped_total{stream}}.
 */
public final class AcidTableGuard {

    private static final Logger log = LoggerFactory.getLogger(AcidTableGuard.class);

    /** Directory names Hive's AcidUtils writes; a non-transactional table never has them. */
    static final Pattern ACID_DIRECTORY = Pattern.compile(
            "^(base_\\d+|delta_\\d+_\\d+(_\\d+)?|delete_delta_\\d+_\\d+(_\\d+)?)(_v\\d+)?$");

    private final StateStore stateStore;           // nullable: in-memory only
    private final DaemonConfig.AcidAction action;
    private final Consumer<String> onSkip;          // stream label: "metadata" or "files"

    private final Set<String>         excluded  = ConcurrentHashMap.newKeySet();
    private final Map<String, String> locations = new ConcurrentHashMap<>(); // path -> db.table
    private final Set<String>         warned    = ConcurrentHashMap.newKeySet();
    private final LongAdder           metadataSkipped = new LongAdder();
    private final LongAdder           filesSkipped    = new LongAdder();

    public AcidTableGuard(StateStore stateStore, DaemonConfig.AcidAction action, Consumer<String> onSkip) {
        this.stateStore = stateStore;
        this.action     = Objects.requireNonNull(action, "action");
        this.onSkip     = onSkip == null ? s -> { } : onSkip;
    }

    // ── Stream wrappers ────────────────────────────────────────────────────

    public Consumer<HmsEvent> hms(Consumer<HmsEvent> downstream) {
        return event -> {
            if (event != null && excludes(event)) {
                metadataSkipped.increment();
                onSkip.accept("metadata");
                return;
            }
            downstream.accept(event);
        };
    }

    public Consumer<HdfsEvent> hdfs(Consumer<HdfsEvent> downstream) {
        return event -> {
            if (event != null && (excludesPath(event.getPath()) || excludesPath(event.getDestPath()))) {
                filesSkipped.increment();
                onSkip.accept("files");
                return;
            }
            downstream.accept(event);
        };
    }

    /**
     * Applies the file rule to catch-up output (FSImage seeding and edit-log
     * replay), which bypasses the correlator. HMS-only entries pass: catch-up
     * emits none, and the metadata bootstrap skips ACID tables itself.
     */
    public List<CorrelatedEvent> filterCatchup(List<CorrelatedEvent> events) {
        List<CorrelatedEvent> kept = new ArrayList<>(events.size());
        for (CorrelatedEvent e : events) {
            HdfsEvent h = e.getHdfsEvent();
            if (h != null && (excludesPath(h.getPath()) || excludesPath(h.getDestPath()))) {
                filesSkipped.increment();
                onSkip.accept("files");
                continue;
            }
            kept.add(e);
        }
        return kept;
    }

    // ── Decisions ──────────────────────────────────────────────────────────

    /** True when the event concerns an ACID table; records the table when this event says so. */
    boolean excludes(HmsEvent event) {
        Table table = tableObject(event.getMessageBody());
        if (table != null && isTransactional(table)) {
            String db   = table.getDbName()    != null ? table.getDbName()    : event.getDatabase();
            String name = table.getTableName() != null ? table.getTableName() : event.getTable();
            String location = table.getSd() != null ? table.getSd().getLocation() : null;
            exclude(db, name, location, describe(table));
            if (event.getTable() != null
                    && !(key(db, name).equals(key(event.getDatabase(), event.getTable())))) {
                // A rename carries the old name on the envelope, the new one in the object.
                exclude(event.getDatabase(), event.getTable(), location, describe(table));
            }
            return true;
        }
        return event.getDatabase() != null && event.getTable() != null
                && isExcluded(event.getDatabase(), event.getTable());
    }

    boolean excludesPath(String path) {
        if (path == null || path.isEmpty()) return false;
        String local = clusterLocal(path);
        for (Map.Entry<String, String> e : locations.entrySet()) {
            if (local.equals(e.getKey()) || local.startsWith(e.getKey() + "/")) {
                warnOnce(e.getValue(), "files of ACID table " + e.getValue() + " are not copied");
                return true;
            }
        }
        String[] segments = local.split("/");
        for (int i = 0; i < segments.length; i++) {
            if (ACID_DIRECTORY.matcher(segments[i]).matches()) {
                // Partition directories are stepped over so a partitioned table
                // is reported once rather than once per partition.
                int end = i;
                while (end > 0 && segments[end - 1].contains("=")) end--;
                String dir = String.join("/", java.util.Arrays.copyOfRange(segments, 0, end));
                if (dir.isEmpty()) dir = "/";
                warnOnce(dir, "files under " + dir + " are not copied: the path holds the Hive ACID "
                        + "directory " + segments[i]);
                return true;
            }
        }
        return false;
    }

    private void exclude(String db, String table, String location, String why) {
        String key = key(db, table);
        excluded.add(key);
        String local = location == null ? null : clusterLocal(location);
        if (local != null && !local.isEmpty() && !"/".equals(local)) {
            locations.put(local.endsWith("/") ? local.substring(0, local.length() - 1) : local, key);
        }
        if (stateStore != null) {
            try {
                stateStore.markAcidExcluded(db, table);
            } catch (Exception e) {
                log.warn("Could not record ACID exclusion of {} in the state store; it stays "
                        + "excluded in memory", key, e);
            }
        }
        if (warned.add(key)) {
            log.warn("Hive ACID table {} is EXCLUDED from replication ({}; acidAction={}): a file "
                    + "copy cannot carry Hive transaction state, so its metadata is not replayed and "
                    + "its files are not copied from now on. Convert it to an external or Iceberg "
                    + "table, or keep it out of the replication filter.", key, why, action);
        }
    }

    private boolean isExcluded(String db, String table) {
        String key = key(db, table);
        if (excluded.contains(key)) return true;
        if (stateStore == null) return false;
        try {
            if (stateStore.isAcidExcluded(db, table)) {
                excluded.add(key);
                return true;
            }
        } catch (Exception e) {
            log.debug("ACID exclusion lookup failed for {}", key, e);
        }
        return false;
    }

    private void warnOnce(String key, String message) {
        if (warned.add(key)) {
            log.warn("Hive ACID table EXCLUDED from replication (acidAction={}): {}. A file copy "
                    + "cannot carry Hive transaction state.", action, message);
        }
    }

    public long metadataEventsSkipped() { return metadataSkipped.sum(); }
    public long filesSkipped()          { return filesSkipped.sum(); }

    // ── Parsing ────────────────────────────────────────────────────────────

    /**
     * The table object a notification body carries: {@code tableObjAfterJson}
     * for ALTER_TABLE, {@code tableObjJson} for the rest. Hive 3 writes it as
     * Thrift TJSON inside a JSON string. Null when the body carries none or is
     * not JSON (a compressed message format); the file rule still applies.
     */
    static Table tableObject(String body) {
        if (body == null || body.isEmpty()) return null;
        try {
            JsonNode root = JsonMapper.instance().readTree(body);
            for (String field : new String[] {"tableObjAfterJson", "tableObjJson"}) {
                JsonNode node = root.get(field);
                if (node == null || node.isNull()) continue;
                String tjson = node.isTextual() ? node.asText() : node.toString();
                Table table = new Table();
                new TDeserializer(new TJSONProtocol.Factory()).deserialize(table, tjson, "UTF-8");
                return table;
            }
        } catch (Exception e) {
            log.debug("HMS event body carries no readable table object", e);
        }
        return null;
    }

    static boolean isTransactional(Table t) {
        if (t.getParameters() == null) return false;
        for (Map.Entry<String, String> p : t.getParameters().entrySet()) {
            if ("transactional".equalsIgnoreCase(p.getKey())
                    && p.getValue() != null && "true".equalsIgnoreCase(p.getValue().trim())) {
                return true;
            }
        }
        return false;
    }

    private static String describe(Table t) {
        String props = t.getParameters() == null ? null : t.getParameters().get("transactional_properties");
        return props == null ? "transactional=true" : "transactional=true, transactional_properties=" + props;
    }

    private static String key(String db, String table) {
        return String.valueOf(db).toLowerCase(Locale.ROOT) + "." + String.valueOf(table).toLowerCase(Locale.ROOT);
    }

    /** Strips scheme and authority: hdfs://nn:8020/warehouse/x becomes /warehouse/x. */
    static String clusterLocal(String location) {
        String l = location.trim();
        if (l.contains("://")) {
            try {
                String p = URI.create(l).getPath();
                return p == null || p.isEmpty() ? "/" : p;
            } catch (IllegalArgumentException e) {
                int i = l.indexOf('/', l.indexOf("://") + 3);
                return i < 0 ? "/" : l.substring(i);
            }
        }
        return l;
    }
}
