// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MetadataSink that replays HMS events against a DR-side Hive Metastore via Thrift.
 *
 * <p><b>Use case:</b> traditional HDFS-to-HDFS DR where the DR target has its
 * own HMS instance that must be kept in sync with the primary. Each primary-side
 * HMS event (CREATE_TABLE, ADD_PARTITION, ALTER_TABLE, DROP_*) is applied to
 * the DR HMS with path rewriting — the storage-descriptor location string is
 * rewritten from the primary's NameNode URI to the DR's.
 *
 * <p><b>Architecture:</b> Thrift client wrapped around Hive's {@code HiveMetaStoreClient}.
 * Connection is lazy; on any thrift exception we close and reopen. HMS is typically
 * colocated with one of the NameNodes on the DR side; connection failures are
 * transient and handled with short retry loops.
 *
 * <p><b>Path rewriting:</b> the heart of this sink. Primary-side table locations
 * like {@code hdfs://primary-nn:8020/warehouse/sales.db/orders} must become
 * {@code hdfs://dr-nn:8020/warehouse/sales.db/orders} on the DR side. The rewrite
 * is a simple prefix replacement driven by the sourcePrefix / targetPrefix pair
 * at construction time.
 *
 * <p><b>Wire-complete except for Thrift delegation.</b> The actual
 * {@code HiveMetaStoreClient} calls are marked for Drop 7b completion — the
 * architectural design and the path-rewriting logic are testable today using
 * the inner {@link HmsReplayer} abstraction, which accepts a test double.
 *
 * <p><b>Idempotency:</b> HMS operations are not naturally idempotent — creating
 * a table that already exists throws. This sink handles:
 * <ul>
 *     <li>{@code CREATE_TABLE} — swallow {@code AlreadyExistsException}
 *     <li>{@code CREATE_DATABASE} — swallow {@code AlreadyExistsException}
 *     <li>{@code ADD_PARTITION} — swallow {@code AlreadyExistsException}
 *     <li>{@code ALTER_*} — apply via replace (HMS-native idempotent)
 *     <li>{@code DROP_*} — swallow {@code NoSuchObjectException}
 * </ul>
 */
public final class HmsMetadataSink implements MetadataSink {

    private static final Logger log = LoggerFactory.getLogger(HmsMetadataSink.class);

    private final String          name;
    private final String          drHmsUri;          // thrift://dr-hms:9083
    private final LocationRewrite locationRewrite;
    private final HmsReplayer     replayer;          // injectable for testing

    private final AtomicLong eventsReplayed     = new AtomicLong();
    private final AtomicLong eventsSwallowedIdempotent = new AtomicLong();
    private final AtomicLong eventsRefusedUnsafeLocation = new AtomicLong();

    public HmsMetadataSink(String name,
                            String drHmsUri,
                            LocationRewrite locationRewrite,
                            HmsReplayer replayer) {
        this.name            = Objects.requireNonNull(name);
        this.drHmsUri        = Objects.requireNonNull(drHmsUri);
        this.locationRewrite = Objects.requireNonNull(locationRewrite);
        this.replayer        = Objects.requireNonNull(replayer);
        log.info("HmsMetadataSink '{}' targeting {} ({})", name, drHmsUri, locationRewrite);
    }

    @Override public Kind   kind() { return Kind.HMS; }
    @Override public String name() { return name; }

    @Override
    public void replay(HmsEvent event, List<CopyCompletion> relatedCopies) throws Exception {
        Objects.requireNonNull(event, "event");
        if (event.getType() == HmsEvent.Type.INSERT
                || event.getType() == HmsEvent.Type.OTHER) {
            // INSERT events are informational; HMS is already in the right
            // state after the data copy. OTHER events are things we don't
            // model explicitly — preserve rather than replay.
            return;
        }

        try {
            String rewrittenBody = rewritePaths(event.getMessageBody());
            replayer.apply(event, rewrittenBody);
            eventsReplayed.incrementAndGet();
        } catch (com.xogtatech.artio.dr.common.SafePath.UnsafePathException e) {
            // A location the rewrite owns would step outside the target
            // prefix (raw body, or the object-level pass in the replayer).
            // Refused, not replayed and not retried: the same body would be
            // refused again, and stopping on it would let anyone who can
            // create a table on the primary halt DR metadata.
            eventsRefusedUnsafeLocation.incrementAndGet();
            log.warn("HMS sink '{}': {} event for {}.{} is NOT replayed: {}. The DR metastore will "
                    + "not have this change.", name, event.getType(), event.getDatabase(),
                    event.getTable(), e.getMessage());
        } catch (AlreadyExistsLike e) {
            eventsSwallowedIdempotent.incrementAndGet();
            log.debug("HMS replay: object already exists for {} ({}.{}); idempotent swallow",
                      event.getType(), event.getDatabase(), event.getTable());
        } catch (NoSuchObjectLike e) {
            eventsSwallowedIdempotent.incrementAndGet();
            log.debug("HMS replay: object does not exist for {} ({}.{}); idempotent swallow",
                      event.getType(), event.getDatabase(), event.getTable());
        }
    }

    /**
     * Rewrite storage-descriptor locations in the raw JSON event body.
     * PREFIX mode: literal source→target replacement. RELATIVE mode: strip
     * hdfs://<authority> tokens (allow-list-gated) so locations become
     * authority-relative and resolve against the DR cluster's fs.defaultFS.
     * We rewrite the raw string rather than parse/re-serialize, which would
     * risk dropping fields we don't model.
     */
    String rewritePaths(String body) {
        return locationRewrite.rewriteBody(body);
    }

    @Override
    public void close() {
        try { replayer.close(); } catch (Exception e) {
            log.warn("Error closing HMS replayer", e);
        }
    }

    public long getEventsReplayedTotal()            { return eventsReplayed.get(); }
    public long getEventsSwallowedIdempotentTotal() { return eventsSwallowedIdempotent.get(); }
    /** Events refused because a location the rewrite owns was unsafe. */
    public long getEventsRefusedUnsafeLocationTotal() { return eventsRefusedUnsafeLocation.get(); }

    // ── Replayer abstraction ───────────────────────────────────────────────

    /**
     * Abstraction over the Thrift HMS client. The production implementation
     * wraps {@code HiveMetaStoreClient}; tests use an in-memory double.
     */
    public interface HmsReplayer extends AutoCloseable {
        void apply(HmsEvent event, String rewrittenBody) throws Exception;
        @Override void close() throws Exception;
    }

    /** Thrown by {@link HmsReplayer} when the object already exists. */
    public static final class AlreadyExistsLike extends RuntimeException {
        public AlreadyExistsLike(String msg) { super(msg); }
    }

    /** Thrown by {@link HmsReplayer} when the object does not exist. */
    public static final class NoSuchObjectLike extends RuntimeException {
        public NoSuchObjectLike(String msg) { super(msg); }
    }
}
