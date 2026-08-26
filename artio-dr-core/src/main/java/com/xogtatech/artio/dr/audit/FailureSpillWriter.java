/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.audit;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.xogtatech.artio.dr.common.BatchOutcome;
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
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Writes per-task failure detail to HDFS as JSONL when a batch's failure count
 * exceeds the inline threshold.
 *
 * <p>Storage layout:
 * <pre>
 *   {spillDir}/{yyyy-MM-dd}/{batchId}-{uuid}.jsonl
 * </pre>
 *
 * <p>Each line is a self-contained JSON object describing one failed task.
 * Operators can grep, jq, or load these with Spark for forensic analysis.
 *
 * <p>Trigger policy (owned by {@link JdbcAuditWriter}):
 * <ul>
 *     <li>{@code failedCount <= inlineThreshold} → stored inline in DB row
 *     <li>{@code failedCount > inlineThreshold}  → stored in spill file;
 *         DB row gets {@code failure_spill_path} only
 * </ul>
 *
 * <p>This class is intentionally small and stateless — the atomic write pattern
 * is staging file + rename-into-date-directory. Concurrent writers never
 * collide thanks to UUID suffixes.
 */
public final class FailureSpillWriter {

    private static final Logger log = LoggerFactory.getLogger(FailureSpillWriter.class);

    private final URI          nameNodeUri;
    private final String       spillDir;
    private final ObjectMapper json = JsonMapper.instance();

    private final AtomicLong spillsWritten     = new AtomicLong();
    private final AtomicLong spillBytesWritten = new AtomicLong();

    public FailureSpillWriter(URI nameNodeUri, String spillDir) {
        this.nameNodeUri = nameNodeUri;
        this.spillDir    = spillDir.endsWith("/") ? spillDir.substring(0, spillDir.length() - 1) : spillDir;
    }

    /**
     * Write the full list of failed txIds as JSONL. Returns the HDFS path of
     * the written spill file, or null if the write failed (caller should
     * continue with the DB write regardless — audit is fire-and-forget).
     */
    public String writeSpill(BatchOutcome outcome) {
        LocalDate today = LocalDate.ofInstant(Instant.now(), ZoneOffset.UTC);
        String dayDir   = spillDir + "/" + today.toString();
        String fileName = outcome.getBatchId() + "-" + UUID.randomUUID().toString().substring(0, 8) + ".jsonl";
        String stagingPath = dayDir + "/." + fileName + ".inprogress";
        String finalPath   = dayDir + "/" + fileName;

        try {
            Configuration conf = new Configuration();
            FileSystem fs = FileSystem.get(nameNodeUri, conf);
            Path dayDirPath = new Path(dayDir);
            if (!fs.exists(dayDirPath)) fs.mkdirs(dayDirPath);

            long bytesWritten = 0;
            try (FSDataOutputStream out = fs.create(new Path(stagingPath), true)) {
                for (Long txId : outcome.getFailedTxIds()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("batch_id",       outcome.getBatchId());
                    row.put("canonical_path", outcome.getCanonicalPath());
                    row.put("tx_id",          txId);
                    row.put("status",         "FAILED");
                    row.put("failure_sample", outcome.getFailureSample());
                    row.put("completed_at",   outcome.getCompletedAt().toString());
                    byte[] bytes = json.writeValueAsBytes(row);
                    out.write(bytes);
                    out.write('\n');
                    bytesWritten += bytes.length + 1;
                }
                out.hflush();
            }

            boolean renamed = fs.rename(new Path(stagingPath), new Path(finalPath));
            if (!renamed) {
                fs.delete(new Path(stagingPath), false);
                throw new IOException("rename staging -> final returned false");
            }

            spillsWritten.incrementAndGet();
            spillBytesWritten.addAndGet(bytesWritten);
            log.info("Wrote failure spill {} ({} failed tasks, {} bytes)",
                     finalPath, outcome.getFailedTxIds().size(), bytesWritten);
            return finalPath;
        } catch (Exception e) {
            log.warn("Failure spill write failed for batch {} — audit will proceed without spill path",
                     outcome.getBatchId(), e);
            return null;
        }
    }

    public long getSpillsWritten()     { return spillsWritten.get(); }
    public long getSpillBytesWritten() { return spillBytesWritten.get(); }
}
