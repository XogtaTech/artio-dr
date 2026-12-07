/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

/**
 * MetadataSink that replays HMS events against AWS Glue Data Catalog.
 *
 * <p><b>Use case:</b> cloud-migration paths where DR lives on S3 and the
 * AWS-native catalog is Glue rather than Hive Metastore. When Athena, EMR,
 * or other AWS services need to query the DR data using the same schema as
 * the primary Hive tables, Glue is the backing store they consume.
 *
 * <p><b>Architecture:</b> wraps the AWS SDK v2 Glue client behind the
 * {@link HmsMetadataSink.HmsReplayer} interface so it composes with HMS
 * replay. Tables are created in a Glue database named after the Hive database
 * (the Hive→Glue naming conversion is 1:1 for simple cases; operators with
 * Lake Formation LF-tag filtering will want to customize).
 *
 * <p><b>The replayer.</b> {@code GlueSdkReplayer} makes the AWS SDK v2
 * calls (createDatabase, createTable, updateTable, deleteTable,
 * batchCreatePartition, deletePartition), loaded by class name so the SDK stays
 * an optional dependency. {@code GlueSdkReplayerTest} checks the Hive-to-Glue
 * object mapping; it has not been run against a live Glue catalog.
 *
 * <p><b>Why this wraps {@code HmsMetadataSink} rather than implementing
 * {@code MetadataSink} directly:</b> most of the logic (idempotency swallow,
 * path rewriting, counter tracking) is generic across HMS and Glue. Making
 * Glue a replayer inside the HMS sink avoids duplicating those ~80 lines.
 * The sink-kind reported to observability is {@code GLUE}, distinguishing it
 * from the Thrift-HMS case.
 */
public final class GlueMetadataSink implements MetadataSink {

    private static final Logger log = LoggerFactory.getLogger(GlueMetadataSink.class);

    private final String              name;
    private final String              region;
    private final String              catalogId;     // null → caller's default AWS account
    private final String              sourcePrefix;
    private final String              targetPrefix;
    private final GlueReplayer        replayer;

    private final AtomicLong eventsReplayed = new AtomicLong();

    public GlueMetadataSink(String name,
                             String region,
                             String catalogId,
                             String sourcePrefix,
                             String targetPrefix,
                             GlueReplayer replayer) {
        this.name         = Objects.requireNonNull(name);
        this.region       = Objects.requireNonNull(region);
        this.catalogId    = catalogId;
        this.sourcePrefix = Objects.requireNonNull(sourcePrefix);
        this.targetPrefix = Objects.requireNonNull(targetPrefix);
        this.replayer     = Objects.requireNonNull(replayer);
        log.info("GlueMetadataSink '{}' region={} catalogId={} (rewriting {} → {})",
                 name, region, catalogId, sourcePrefix, targetPrefix);
    }

    @Override public Kind   kind() { return Kind.GLUE; }
    @Override public String name() { return name; }

    @Override
    public void replay(HmsEvent event, List<CopyCompletion> relatedCopies) throws Exception {
        Objects.requireNonNull(event, "event");
        if (event.getType() == HmsEvent.Type.INSERT
                || event.getType() == HmsEvent.Type.OTHER) {
            return;
        }

        String rewrittenBody = event.getMessageBody();
        if (rewrittenBody != null && !sourcePrefix.isEmpty()) {
            rewrittenBody = rewrittenBody.replace(sourcePrefix, targetPrefix);
        }

        replayer.apply(event, rewrittenBody);
        eventsReplayed.incrementAndGet();
    }

    @Override
    public void close() {
        try { replayer.close(); } catch (Exception e) {
            log.warn("Error closing Glue replayer", e);
        }
    }

    public long getEventsReplayedTotal() { return eventsReplayed.get(); }

    // ── Replayer abstraction ───────────────────────────────────────────────

    /**
     * Abstraction over the AWS Glue SDK client. The production implementation
     * wraps {@code GlueClient} from {@code software.amazon.awssdk:glue}; tests
     * use an in-memory double.
     *
     * <p>Completing this for a real AWS account requires:
     * <ul>
     *     <li>AWS SDK v2 {@code glue} artifact on the operator's runtime classpath
     *     <li>IAM credentials for Glue:CreateTable / UpdateTable / BatchCreatePartition
     *     <li>Operator-supplied catalog ID (typically their account ID)
     *     <li>Schema translation between Hive column types and Glue column types —
     *         mostly 1:1 but some edge cases (complex UDTs, Hive-specific decimal
     *         precision) need explicit mapping
     * </ul>
     */
    public interface GlueReplayer extends AutoCloseable {
        void apply(HmsEvent event, String rewrittenBody) throws Exception;
        @Override void close() throws Exception;
    }
}
