// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.state;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.ObjectReader;
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.JsonMapper;
import com.xogtatech.artio.dr.common.Watermarks;
import org.apache.curator.framework.CuratorFramework;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.data.Stat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.locks.LockSupport;
import java.util.function.UnaryOperator;

/**
 * ZooKeeper-backed {@link StateStore} using Apache Curator.
 *
 * <p>This store is shared between the active and passive daemon nodes. All writes
 * are durable; reads observe the last committed value. ZK session loss is handled
 * by Curator's built-in retry policies, configured at the {@link CuratorFramework}
 * construction site (see {@code CuratorFactory}).
 *
 * <p>Binary format: JSON via Jackson for complex types ({@link Watermarks}); plain
 * UTF-8 strings for simple scalars ({@link DaemonPhase} name, Spark appId). ACID
 * exclusions are empty znodes at {@code /acid/{db}/{table}} — presence indicates
 * exclusion.
 */
public final class ZkStateStore implements StateStore {

    private static final Logger log = LoggerFactory.getLogger(ZkStateStore.class);

    private final CuratorFramework curator;
    private final ObjectMapper json = JsonMapper.instance();

    /**
     * Strict watermark reader: every field present and non-null, no unknown
     * key, nothing after the document. A missing position read as zero would
     * silently move a stream's resume point, so any other shape is refused.
     * Mirrors the Go daemon's {@code zkstate.DecodeWatermarks}.
     */
    static final ObjectReader WATERMARKS = JsonMapper.instance().readerFor(Watermarks.class)
            .with(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES,
                  DeserializationFeature.FAIL_ON_MISSING_CREATOR_PROPERTIES,
                  DeserializationFeature.FAIL_ON_NULL_CREATOR_PROPERTIES,
                  DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES,
                  DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    /**
     * Serializes watermark read-modify-write cycles. The HDFS poller thread and
     * the HMS poller thread both checkpoint through this store; without this
     * lock their interleaved read-then-write cycles can lose each other's
     * updates (a lost update silently regresses one stream's resume position).
     * Mirrors the Go daemon's {@code zkstate.Client.watermarkMu}.
     */
    private final Object watermarkLock = new Object();

    public ZkStateStore(CuratorFramework curator) {
        this.curator = Objects.requireNonNull(curator, "curator");
    }

    @Override
    public void start() throws Exception {
        ensurePathIfAbsent(ZkPaths.ELECTION_ROOT);
        ensurePathIfAbsent(ZkPaths.ACID_ROOT);
        ensurePathIfAbsent("/spark");
        log.info("ZkStateStore initialized (namespace={})", curator.getNamespace());
    }

    // ── Watermarks ─────────────────────────────────────────────────────────

    @Override
    public Watermarks readWatermarks() throws Exception {
        synchronized (watermarkLock) {
            byte[] bytes;
            try {
                bytes = curator.getData().forPath(ZkPaths.WATERMARKS);
            } catch (KeeperException.NoNodeException e) {
                return Watermarks.uninitialized();
            }
            return WATERMARKS.readValue(bytes);
        }
    }

    @Override
    public void writeWatermarks(Watermarks watermarks) throws Exception {
        synchronized (watermarkLock) {
            byte[] bytes = json.writeValueAsBytes(watermarks);
            setOrCreate(ZkPaths.WATERMARKS, bytes);
        }
    }

    @Override
    public Watermarks advanceHdfsTxId(long newTxId) throws Exception {
        return advance(w -> newTxId <= w.getLastHdfsTxId() ? w : w.withHdfsTxId(newTxId));
    }

    @Override
    public Watermarks advanceHmsEventId(long newEventId) throws Exception {
        return advance(w -> newEventId <= w.getLastHmsEventId() ? w : w.withHmsEventId(newEventId));
    }

    /** How many times an advance re-reads after another writer got there first. */
    static final int MAX_ADVANCE_ATTEMPTS = 100;

    /**
     * One watermark advance as a ZooKeeper compare-and-set: read the record
     * and its version, apply {@code step}, and write only if the version is
     * still the one read ({@code setData().withVersion}); a create races the
     * same way. When another writer — the other poller in this JVM, or another
     * daemon's store — got there first, the write is refused with
     * BadVersion/NodeExists and the advance starts again from what that
     * writer left, so neither stream's progress can be overwritten by a stale
     * read. The monitor only keeps this JVM's two pollers from spinning
     * against each other; correctness across stores is the version check.
     */
    private Watermarks advance(UnaryOperator<Watermarks> step) throws Exception {
        synchronized (watermarkLock) {
            for (int attempt = 0; attempt < MAX_ADVANCE_ATTEMPTS; attempt++) {
                Stat stat = new Stat();
                Watermarks current;
                boolean exists = true;
                try {
                    current = WATERMARKS.readValue(curator.getData().storingStatIn(stat).forPath(ZkPaths.WATERMARKS));
                } catch (KeeperException.NoNodeException e) {
                    current = Watermarks.uninitialized();
                    exists = false;
                }
                Watermarks next = step.apply(current);
                if (next == current) return current;
                byte[] bytes = json.writeValueAsBytes(next);
                try {
                    if (exists) {
                        curator.setData().withVersion(stat.getVersion()).forPath(ZkPaths.WATERMARKS, bytes);
                    } else {
                        curator.create().creatingParentsIfNeeded().forPath(ZkPaths.WATERMARKS, bytes);
                    }
                    return next;
                } catch (KeeperException.BadVersionException | KeeperException.NodeExistsException
                         | KeeperException.NoNodeException raced) {
                    log.debug("watermark advance raced another writer; re-reading (attempt {})", attempt + 1);
                    // A random, growing wait before the re-read, so two
                    // writers in lockstep cannot keep colliding.
                    LockSupport.parkNanos(ThreadLocalRandom.current()
                            .nextLong(Math.min(attempt + 1, 20) * 1_000_000L));
                }
            }
            throw new IllegalStateException("watermark advance lost " + MAX_ADVANCE_ATTEMPTS
                    + " compare-and-set races in a row; another writer is advancing the same record continuously");
        }
    }

    // ── Phase ──────────────────────────────────────────────────────────────

    @Override
    public DaemonPhase readPhase() throws Exception {
        byte[] bytes;
        try {
            bytes = curator.getData().forPath(ZkPaths.PHASE);
        } catch (KeeperException.NoNodeException e) {
            return DaemonPhase.STARTING;
        }
        String name = new String(bytes, StandardCharsets.UTF_8);
        try {
            return DaemonPhase.valueOf(name);
        } catch (IllegalArgumentException e) {
            log.warn("Unknown phase value in ZK: '{}' — defaulting to STARTING", name);
            return DaemonPhase.STARTING;
        }
    }

    @Override
    public void writePhase(DaemonPhase phase) throws Exception {
        setOrCreate(ZkPaths.PHASE, phase.name().getBytes(StandardCharsets.UTF_8));
        log.info("Phase transition → {}", phase);
    }

    // ── Spark appId ────────────────────────────────────────────────────────

    @Override
    public String readSparkAppId() throws Exception {
        byte[] bytes;
        try {
            bytes = curator.getData().forPath(ZkPaths.SPARK_APP_ID);
        } catch (KeeperException.NoNodeException e) {
            return null;
        }
        String s = new String(bytes, StandardCharsets.UTF_8);
        return s.isBlank() ? null : s;
    }

    @Override
    public void writeSparkAppId(String appId) throws Exception {
        Objects.requireNonNull(appId, "appId");
        setOrCreate(ZkPaths.SPARK_APP_ID, appId.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public void clearSparkAppId() throws Exception {
        try {
            curator.delete().forPath(ZkPaths.SPARK_APP_ID);
        } catch (KeeperException.NoNodeException ignored) {
            // already absent — desired state achieved
        }
    }

    // ── ACID exclusion ─────────────────────────────────────────────────────

    @Override
    public boolean isAcidExcluded(String database, String table) throws Exception {
        return curator.checkExists().forPath(ZkPaths.acidTable(database, table)) != null;
    }

    @Override
    public void markAcidExcluded(String database, String table) throws Exception {
        String path = ZkPaths.acidTable(database, table);
        try {
            curator.create().creatingParentsIfNeeded().forPath(path, new byte[0]);
            log.warn("ACID table excluded from DR: {}.{}", database, table);
        } catch (KeeperException.NodeExistsException e) {
            // already excluded — idempotent no-op
        }
    }

    @Override
    public int countAcidExcluded() throws Exception {
        int count = 0;
        List<String> dbs;
        try {
            dbs = curator.getChildren().forPath(ZkPaths.ACID_ROOT);
        } catch (KeeperException.NoNodeException e) {
            return 0;
        }
        for (String db : dbs) {
            try {
                count += curator.getChildren().forPath(ZkPaths.ACID_ROOT + "/" + db).size();
            } catch (KeeperException.NoNodeException ignored) {
                // race: db removed between listings — skip
            }
        }
        return count;
    }

    // ── In-flight batch tracking ───────────────────────────────────────────

    @Override
    public void markInflight(String batchId, String canonicalPath,
                              long firstTxId, long lastTxId) throws Exception {
        byte[] payload = json.writeValueAsBytes(new InflightRecord(
                batchId, canonicalPath, firstTxId, lastTxId, System.currentTimeMillis()));
        try {
            curator.create().creatingParentsIfNeeded().forPath(ZkPaths.inflightBatch(batchId), payload);
        } catch (KeeperException.NodeExistsException e) {
            // Restart — overwrite with latest metadata
            curator.setData().forPath(ZkPaths.inflightBatch(batchId), payload);
        }
    }

    @Override
    public void clearInflight(String batchId) throws Exception {
        try {
            curator.delete().forPath(ZkPaths.inflightBatch(batchId));
        } catch (KeeperException.NoNodeException ignored) {
            // Already gone — idempotent
        }
    }

    @Override
    public java.util.Set<String> readInflightBatchIds() throws Exception {
        ensurePathIfAbsent(ZkPaths.INFLIGHT_ROOT);
        List<String> children = curator.getChildren().forPath(ZkPaths.INFLIGHT_ROOT);
        return new java.util.HashSet<>(children);
    }

    /** Internal record persisted under /inflight/{batchId}. */
    private static final class InflightRecord {
        @com.fasterxml.jackson.annotation.JsonProperty public String batchId;
        @com.fasterxml.jackson.annotation.JsonProperty public String canonicalPath;
        @com.fasterxml.jackson.annotation.JsonProperty public long firstTxId;
        @com.fasterxml.jackson.annotation.JsonProperty public long lastTxId;
        @com.fasterxml.jackson.annotation.JsonProperty public long recordedAtMs;

        public InflightRecord() {}

        InflightRecord(String batchId, String canonicalPath, long firstTxId,
                       long lastTxId, long recordedAtMs) {
            this.batchId       = batchId;
            this.canonicalPath = canonicalPath;
            this.firstTxId     = firstTxId;
            this.lastTxId      = lastTxId;
            this.recordedAtMs  = recordedAtMs;
        }
    }

    // ── Private helpers ────────────────────────────────────────────────────

    private void ensurePathIfAbsent(String path) throws Exception {
        try {
            curator.create().creatingParentsIfNeeded().forPath(path);
        } catch (KeeperException.NodeExistsException ignored) {
            // desired state achieved
        }
    }

    private void setOrCreate(String path, byte[] bytes) throws Exception {
        try {
            curator.setData().forPath(path, bytes);
        } catch (KeeperException.NoNodeException e) {
            curator.create().creatingParentsIfNeeded().forPath(path, bytes);
        }
    }

    @Override
    public void close() {
        // Curator lifecycle is managed by its owner (DaemonLifecycle), not by the store.
    }
}
