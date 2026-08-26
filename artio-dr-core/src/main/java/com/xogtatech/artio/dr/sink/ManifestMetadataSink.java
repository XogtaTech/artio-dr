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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.common.JsonMapper;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Metadata sink that emits JSON manifest files to any Hadoop FileSystem-addressable
 * location (HDFS, S3, ADLS Gen2, GCS, MinIO).
 *
 * <p><b>Use case:</b> when the DR target is object storage without a catalog
 * (e.g. a cold-backup bucket on S3), HMS replay is not applicable. A manifest
 * file captures the table/partition mutation in a machine-readable form that
 * downstream consumers — whether another catalog, a rehydration pipeline, or a
 * forensics query — can consume.
 *
 * <p><b>Storage layout:</b>
 * <pre>
 *   {manifestRoot}/{yyyy-MM-dd}/{eventId}-{uuid}.json
 * </pre>
 *
 * <p>One file per HMS event. Files are written atomically using the staging +
 * rename pattern: write to {@code .{name}.inprogress}, then rename to the
 * final name. This sidesteps readers observing partial JSON.
 *
 * <p><b>Content:</b> compact JSON capturing event metadata + all
 * related copy completions (paths, sizes, checksums):
 * <pre>{@code
 * {
 *   "event_id":       42,
 *   "event_type":     "ADD_PARTITION",
 *   "database":       "sales",
 *   "table":          "orders",
 *   "partition_spec": "dt=2026-04-16",
 *   "timestamp":      "2026-04-16T14:30:22Z",
 *   "message_body":   "{...raw HMS JSON...}",
 *   "files": [
 *     {"path":"s3a://backup/sales/orders/dt=2026-04-16/a.parq","bytes":134217728,"sha256":"abc..."},
 *     {"path":"s3a://backup/sales/orders/dt=2026-04-16/b.parq","bytes":134217728,"sha256":"def..."}
 *   ]
 * }
 * }</pre>
 *
 * <p><b>Idempotency:</b> manifest filenames include a UUID, so repeated
 * replay on a restart produces new files rather than overwriting. The
 * operator's downstream tooling should deduplicate by {@code event_id} if
 * exactly-once consumption is required.
 *
 * <p><b>No batching:</b> one file per HMS event. For clusters with high
 * HMS event rates this could create small files on S3. Add batching if
 * operator complaints materialize; as of now, metadata events are sparse
 * relative to data files (dozens per minute, not thousands per second).
 */
public final class ManifestMetadataSink implements MetadataSink {

    private static final Logger log = LoggerFactory.getLogger(ManifestMetadataSink.class);

    private final String       name;
    private final URI          rootUri;     // e.g. s3a://backup/_manifests or hdfs://dr-nn/_manifests
    private final FileSystem   fs;
    private final ObjectMapper json = JsonMapper.instance();

    private final AtomicLong eventsWritten = new AtomicLong();
    private final AtomicLong bytesWritten  = new AtomicLong();

    public ManifestMetadataSink(String name, URI rootUri) throws IOException {
        this.name    = Objects.requireNonNull(name);
        this.rootUri = Objects.requireNonNull(rootUri);
        this.fs      = FileSystem.get(rootUri, new Configuration());
        log.info("ManifestMetadataSink '{}' bound to {}", name, rootUri);
    }

    @Override public Kind   kind() { return Kind.MANIFEST; }
    @Override public String name() { return name; }

    @Override
    public void replay(HmsEvent event, List<CopyCompletion> relatedCopies) throws Exception {
        Objects.requireNonNull(event, "event");
        if (event.getType() == HmsEvent.Type.INSERT
                || event.getType() == HmsEvent.Type.OTHER) {
            // Informational events — not mutations we need to capture in a
            // durable record. Log and skip to keep manifest files meaningful.
            log.debug("Skipping informational event {} for manifest", event.getType());
            return;
        }

        Map<String, Object> manifest = buildManifest(event, relatedCopies);
        byte[] payload = json.writeValueAsBytes(manifest);

        LocalDate today = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        String dayDirPath = rootUri.toString() + "/" + today;
        String baseName   = event.getEventId() + "-" + UUID.randomUUID().toString().substring(0, 8) + ".json";
        Path   finalPath  = new Path(dayDirPath, baseName);
        Path   stageP     = new Path(dayDirPath, "." + baseName + ".inprogress");

        Path dayDir = new Path(dayDirPath);
        if (!fs.exists(dayDir)) fs.mkdirs(dayDir);

        try (FSDataOutputStream out = fs.create(stageP, /*overwrite*/ true)) {
            out.write(payload);
            out.hflush();
        }
        if (!fs.rename(stageP, finalPath)) {
            fs.delete(stageP, false);
            throw new IOException("manifest rename staging -> final returned false: " + finalPath);
        }

        eventsWritten.incrementAndGet();
        bytesWritten.addAndGet(payload.length);
        log.debug("Manifest written: eventId={} type={} path={} ({} bytes)",
                  event.getEventId(), event.getType(), finalPath, payload.length);
    }

    private Map<String, Object> buildManifest(HmsEvent event, List<CopyCompletion> relatedCopies) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("event_id",       event.getEventId());
        m.put("event_type",     event.getType().name());
        m.put("database",       event.getDatabase());
        m.put("table",          event.getTable());
        m.put("partition_spec", event.getPartitionSpec());
        m.put("timestamp",      event.getTimestamp() != null ? event.getTimestamp().toString() : null);
        m.put("message_body",   event.getMessageBody());

        if (relatedCopies != null && !relatedCopies.isEmpty()) {
            java.util.List<Map<String, Object>> files = new java.util.ArrayList<>(relatedCopies.size());
            for (CopyCompletion cc : relatedCopies) {
                if (cc.getStatus() != CopyCompletion.Status.OK) continue;
                Map<String, Object> f = new LinkedHashMap<>();
                f.put("path",        cc.getTargetAddress());
                f.put("bytes",       cc.getBytesTransferred());
                f.put("sha256",      cc.getSha256());
                f.put("sink",        cc.getSinkKind());
                f.put("tx_id",       cc.getTxId());
                f.put("completed_at",
                        cc.getCompletedAt() != null ? cc.getCompletedAt().toString() : null);
                files.add(f);
            }
            m.put("files", files);
        }
        return m;
    }

    @Override
    public void close() {
        try { fs.close(); } catch (IOException ignored) {}
    }

    public long getEventsWrittenTotal() { return eventsWritten.get(); }
    public long getBytesWrittenTotal()  { return bytesWritten.get(); }
}
