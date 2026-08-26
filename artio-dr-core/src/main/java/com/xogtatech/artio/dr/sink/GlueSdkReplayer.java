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

import com.xogtatech.artio.dr.common.HmsEvent;
import org.apache.hadoop.hive.metastore.api.Database;
import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.hadoop.hive.metastore.api.Partition;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.hadoop.hive.metastore.messaging.MessageDeserializer;
import org.apache.hadoop.hive.metastore.messaging.MessageFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.glue.GlueClient;
import software.amazon.awssdk.services.glue.model.AlreadyExistsException;
import software.amazon.awssdk.services.glue.model.BatchCreatePartitionRequest;
import software.amazon.awssdk.services.glue.model.Column;
import software.amazon.awssdk.services.glue.model.CreateDatabaseRequest;
import software.amazon.awssdk.services.glue.model.CreateTableRequest;
import software.amazon.awssdk.services.glue.model.DatabaseInput;
import software.amazon.awssdk.services.glue.model.DeleteDatabaseRequest;
import software.amazon.awssdk.services.glue.model.DeletePartitionRequest;
import software.amazon.awssdk.services.glue.model.DeleteTableRequest;
import software.amazon.awssdk.services.glue.model.EntityNotFoundException;
import software.amazon.awssdk.services.glue.model.PartitionInput;
import software.amazon.awssdk.services.glue.model.SerDeInfo;
import software.amazon.awssdk.services.glue.model.StorageDescriptor;
import software.amazon.awssdk.services.glue.model.TableInput;
import software.amazon.awssdk.services.glue.model.UpdatePartitionRequest;
import software.amazon.awssdk.services.glue.model.UpdateTableRequest;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * AWS SDK v2 implementation of {@link GlueMetadataSink.GlueReplayer}.
 *
 * <p>Translates Hive HMS events into Glue Data Catalog API calls. Exception
 * handling mirrors {@link HmsMetadataSink.HmsReplayer}'s idempotency semantics:
 * {@link AlreadyExistsException} and {@link EntityNotFoundException} are
 * translated into our {@link HmsMetadataSink.AlreadyExistsLike} /
 * {@link HmsMetadataSink.NoSuchObjectLike} markers so the sink's counter
 * tracking works consistently across HMS and Glue deployments.
 *
 * <p><b>Credentials:</b> uses the SDK's default provider chain
 * (env vars, AWS profile, EC2/ECS instance role). Operators wanting a
 * different provider (e.g. IAM Identity Center with an explicit SSO
 * profile) can construct a {@code GlueClient} themselves and inject it via
 * the {@link #GlueSdkReplayer(GlueClient, String)} constructor.
 *
 * <p><b>Schema translation:</b> Hive column types map 1:1 to Glue column
 * type strings for primitive types. Complex types (ARRAY, MAP, STRUCT,
 * UNIONTYPE) are passed through as-is — Glue accepts the Hive type syntax
 * verbatim. Decimal precision/scale in the form {@code decimal(p,s)} is also
 * passed through.
 */
public final class GlueSdkReplayer implements GlueMetadataSink.GlueReplayer {

    private static final Logger log = LoggerFactory.getLogger(GlueSdkReplayer.class);

    private final GlueClient          glue;
    private final String              catalogId;    // null → caller's default AWS account
    private final MessageDeserializer deserializer;

    /** Build a replayer targeting the given region, using the SDK default credentials chain. */
    public GlueSdkReplayer(String region, String catalogId) {
        this(GlueClient.builder().region(Region.of(region)).build(), catalogId);
    }

    /**
     * Build a replayer with explicit static credentials — the path used when
     * the operator supplies Vault-resolved {@code accessKey}/{@code secretKey}
     * sink options instead of relying on the instance-profile chain.
     */
    public GlueSdkReplayer(String region, String catalogId,
                           String accessKey, String secretKey) {
        this(region, catalogId, accessKey, secretKey, null);
    }

    /**
     * Full-control constructor for regulated-network deployments:
     * static (Vault-resolved) credentials plus an optional endpoint
     * override targeting a PrivateLink / VPC-endpoint Glue DNS name
     * (e.g. {@code https://vpce-...-glue.us-east-1.vpce.amazonaws.com}) so
     * catalog traffic stays on the private interconnect and never requires
     * an egress proxy. Null endpoint = regional public endpoint via
     * whatever routing the network provides.
     */
    public GlueSdkReplayer(String region, String catalogId,
                           String accessKey, String secretKey, String endpoint) {
        this(buildClient(region, accessKey, secretKey, endpoint), catalogId);
    }

    private static GlueClient buildClient(String region, String accessKey,
                                          String secretKey, String endpoint) {
        software.amazon.awssdk.services.glue.GlueClientBuilder b =
                GlueClient.builder().region(Region.of(region));
        if (accessKey != null && secretKey != null) {
            b.credentialsProvider(
                    software.amazon.awssdk.auth.credentials.StaticCredentialsProvider.create(
                            software.amazon.awssdk.auth.credentials.AwsBasicCredentials.create(
                                    accessKey, secretKey)));
        }
        if (endpoint != null && !endpoint.isBlank()) {
            b.endpointOverride(java.net.URI.create(endpoint));
        }
        return b.build();
    }

    /** Inject a pre-built {@code GlueClient} (for custom credentials or endpoint overrides). */
    public GlueSdkReplayer(GlueClient glue, String catalogId) {
        this.glue         = Objects.requireNonNull(glue);
        this.catalogId    = catalogId;   // nullable
        this.deserializer = MessageFactory.getInstance().getDeserializer();
        log.info("GlueSdkReplayer initialized (catalogId={})", catalogId);
    }

    @Override
    public void apply(HmsEvent event, String rewrittenBody) throws Exception {
        try {
            switch (event.getType()) {
                case CREATE_DATABASE: {
                    // Hive 3.1.3 names this getDatabaseObject(); Hive 4 renamed
                    // it to getDatabase(). Compile against 3.x — the 4.x rename
                    // is a two-line swap documented in HMS_COMPATIBILITY.md.
                    Database db = deserializer.getCreateDatabaseMessage(rewrittenBody).getDatabaseObject();
                    CreateDatabaseRequest.Builder req = CreateDatabaseRequest.builder()
                            .databaseInput(toDatabaseInput(db));
                    if (catalogId != null) req.catalogId(catalogId);
                    glue.createDatabase(req.build());
                    break;
                }
                case DROP_DATABASE: {
                    var msg = deserializer.getDropDatabaseMessage(rewrittenBody);
                    DeleteDatabaseRequest.Builder req = DeleteDatabaseRequest.builder()
                            .name(msg.getDB());
                    if (catalogId != null) req.catalogId(catalogId);
                    glue.deleteDatabase(req.build());
                    break;
                }
                case CREATE_TABLE: {
                    Table t = deserializer.getCreateTableMessage(rewrittenBody).getTableObj();
                    CreateTableRequest.Builder req = CreateTableRequest.builder()
                            .databaseName(t.getDbName())
                            .tableInput(toTableInput(t));
                    if (catalogId != null) req.catalogId(catalogId);
                    glue.createTable(req.build());
                    break;
                }
                case ALTER_TABLE: {
                    var msg = deserializer.getAlterTableMessage(rewrittenBody);
                    Table after = msg.getTableObjAfter();
                    UpdateTableRequest.Builder req = UpdateTableRequest.builder()
                            .databaseName(msg.getDB())
                            .tableInput(toTableInput(after));
                    if (catalogId != null) req.catalogId(catalogId);
                    glue.updateTable(req.build());
                    break;
                }
                case DROP_TABLE: {
                    var msg = deserializer.getDropTableMessage(rewrittenBody);
                    DeleteTableRequest.Builder req = DeleteTableRequest.builder()
                            .databaseName(msg.getDB())
                            .name(msg.getTable());
                    if (catalogId != null) req.catalogId(catalogId);
                    glue.deleteTable(req.build());
                    break;
                }
                case ADD_PARTITION: {
                    var msg = deserializer.getAddPartitionMessage(rewrittenBody);
                    List<PartitionInput> inputs = new ArrayList<>();
                    for (Partition p : msg.getPartitionObjs()) {
                        inputs.add(toPartitionInput(p));
                    }
                    BatchCreatePartitionRequest.Builder req = BatchCreatePartitionRequest.builder()
                            .databaseName(msg.getDB())
                            .tableName(msg.getTable())
                            .partitionInputList(inputs);
                    if (catalogId != null) req.catalogId(catalogId);
                    var resp = glue.batchCreatePartition(req.build());
                    // Batch API does NOT throw on individual AlreadyExists; it returns
                    // an `errors` list. Idempotent swallow for the AlreadyExists entries,
                    // propagate any other error.
                    if (resp.hasErrors() && !resp.errors().isEmpty()) {
                        resp.errors().forEach(err -> {
                            String code = err.errorDetail() != null ? err.errorDetail().errorCode() : "UNKNOWN";
                            if (!"AlreadyExistsException".equals(code)) {
                                throw new RuntimeException("Glue batchCreatePartition partial failure: "
                                        + code + " — " + (err.errorDetail() != null ? err.errorDetail().errorMessage() : ""));
                            }
                        });
                    }
                    break;
                }
                case ALTER_PARTITION: {
                    var msg = deserializer.getAlterPartitionMessage(rewrittenBody);
                    Partition after = msg.getPtnObjAfter();
                    UpdatePartitionRequest.Builder req = UpdatePartitionRequest.builder()
                            .databaseName(msg.getDB())
                            .tableName(msg.getTable())
                            .partitionValueList(after.getValues())
                            .partitionInput(toPartitionInput(after));
                    if (catalogId != null) req.catalogId(catalogId);
                    glue.updatePartition(req.build());
                    break;
                }
                case DROP_PARTITION: {
                    var msg = deserializer.getDropPartitionMessage(rewrittenBody);
                    for (Map<String, String> partSpec : msg.getPartitions()) {
                        try {
                            DeletePartitionRequest.Builder req = DeletePartitionRequest.builder()
                                    .databaseName(msg.getDB())
                                    .tableName(msg.getTable())
                                    .partitionValues(new ArrayList<>(partSpec.values()));
                            if (catalogId != null) req.catalogId(catalogId);
                            glue.deletePartition(req.build());
                        } catch (EntityNotFoundException e) {
                            log.debug("DROP_PARTITION on Glue: {}.{} {} already absent",
                                     msg.getDB(), msg.getTable(), partSpec);
                        }
                    }
                    break;
                }
                case INSERT:
                case OTHER:
                default:
                    // Filtered upstream
                    break;
            }
        } catch (AlreadyExistsException e) {
            throw new HmsMetadataSink.AlreadyExistsLike(e.getMessage());
        } catch (EntityNotFoundException e) {
            throw new HmsMetadataSink.NoSuchObjectLike(e.getMessage());
        }
    }

    // ── Hive → Glue model translation ──────────────────────────────────────

    private DatabaseInput toDatabaseInput(Database db) {
        DatabaseInput.Builder b = DatabaseInput.builder()
                .name(db.getName());
        if (db.isSetDescription())    b.description(db.getDescription());
        if (db.isSetLocationUri())    b.locationUri(db.getLocationUri());
        if (db.isSetParameters())     b.parameters(db.getParameters());
        return b.build();
    }

    private TableInput toTableInput(Table t) {
        TableInput.Builder b = TableInput.builder()
                .name(t.getTableName());
        if (t.isSetOwner())           b.owner(t.getOwner());
        if (t.isSetTableType())       b.tableType(t.getTableType());
        if (t.isSetParameters())      b.parameters(t.getParameters());
        if (t.isSetViewOriginalText())    b.viewOriginalText(t.getViewOriginalText());
        if (t.isSetViewExpandedText())    b.viewExpandedText(t.getViewExpandedText());
        if (t.isSetRetention())       b.retention(t.getRetention());

        if (t.isSetSd())              b.storageDescriptor(toStorageDescriptor(t.getSd()));
        if (t.isSetPartitionKeys())   b.partitionKeys(toColumns(t.getPartitionKeys()));
        return b.build();
    }

    private PartitionInput toPartitionInput(Partition p) {
        PartitionInput.Builder b = PartitionInput.builder();
        if (p.isSetValues())          b.values(p.getValues());
        if (p.isSetParameters())      b.parameters(p.getParameters());
        if (p.isSetSd())              b.storageDescriptor(toStorageDescriptor(p.getSd()));
        return b.build();
    }

    private StorageDescriptor toStorageDescriptor(org.apache.hadoop.hive.metastore.api.StorageDescriptor sd) {
        StorageDescriptor.Builder b = StorageDescriptor.builder();
        if (sd.isSetLocation())              b.location(sd.getLocation());
        if (sd.isSetInputFormat())           b.inputFormat(sd.getInputFormat());
        if (sd.isSetOutputFormat())          b.outputFormat(sd.getOutputFormat());
        if (sd.isSetCompressed())            b.compressed(sd.isCompressed());
        if (sd.isSetNumBuckets())            b.numberOfBuckets(sd.getNumBuckets());
        if (sd.isSetBucketCols())            b.bucketColumns(sd.getBucketCols());
        if (sd.isSetParameters())            b.parameters(sd.getParameters());
        if (sd.isSetCols())                  b.columns(toColumns(sd.getCols()));
        if (sd.isSetSerdeInfo())             b.serdeInfo(toSerdeInfo(sd.getSerdeInfo()));
        return b.build();
    }

    private SerDeInfo toSerdeInfo(org.apache.hadoop.hive.metastore.api.SerDeInfo si) {
        SerDeInfo.Builder b = SerDeInfo.builder();
        if (si.isSetName())                  b.name(si.getName());
        if (si.isSetSerializationLib())      b.serializationLibrary(si.getSerializationLib());
        if (si.isSetParameters())            b.parameters(si.getParameters());
        return b.build();
    }

    private List<Column> toColumns(List<FieldSchema> fs) {
        if (fs == null) return Collections.emptyList();
        List<Column> out = new ArrayList<>(fs.size());
        for (FieldSchema f : fs) {
            Column.Builder b = Column.builder()
                    .name(f.getName())
                    .type(f.getType());
            if (f.getComment() != null) b.comment(f.getComment());
            out.add(b.build());
        }
        return out;
    }

    @Override
    public void close() {
        try { glue.close(); } catch (Exception ignored) {}
    }
}
