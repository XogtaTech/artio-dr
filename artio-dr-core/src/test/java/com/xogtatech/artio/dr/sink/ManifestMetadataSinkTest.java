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

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.common.JsonMapper;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies ManifestMetadataSink against a local FS (file:// URI) so the test
 * runs without HDFS, S3, or any object-store dependency.
 */
class ManifestMetadataSinkTest {

    @TempDir Path tmp;

    private ManifestMetadataSink sink;
    private final ObjectMapper json = JsonMapper.instance();

    @BeforeEach
    void setUp() throws Exception {
        sink = new ManifestMetadataSink("test-manifests", tmp.toUri());
    }

    @AfterEach
    void tearDown() {
        if (sink != null) sink.close();
    }

    @Test
    void writesManifestFileForAddPartition() throws Exception {
        HmsEvent event = new HmsEvent(
                42L,
                HmsEvent.Type.ADD_PARTITION,
                "sales", "orders", "dt=2026-04-16",
                "{\"location\":\"hdfs://nn/warehouse/sales.db/orders/dt=2026-04-16\"}",
                Instant.parse("2026-04-16T14:30:22Z"));

        List<CopyCompletion> copies = List.of(
                new CopyCompletion(100L, CopyCompletion.Status.OK, "S3",
                        "s3a://backup/warehouse/sales.db/orders/dt=2026-04-16/a.parq",
                        1024L, "abc123", null, Instant.now()),
                new CopyCompletion(101L, CopyCompletion.Status.OK, "S3",
                        "s3a://backup/warehouse/sales.db/orders/dt=2026-04-16/b.parq",
                        2048L, "def456", null, Instant.now()),
                new CopyCompletion(102L, CopyCompletion.Status.FAILED, "S3",
                        "s3a://backup/warehouse/sales.db/orders/dt=2026-04-16/c.parq",
                        0L, null, "timeout", Instant.now()));

        sink.replay(event, copies);

        assertThat(sink.getEventsWrittenTotal()).isEqualTo(1L);

        // Exactly one manifest file was written somewhere under the date dir
        Path manifestFile;
        try (Stream<Path> walk = Files.walk(tmp)) {
            manifestFile = walk
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".json"))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no manifest file found"));
        }

        JsonNode root = json.readTree(Files.readAllBytes(manifestFile));
        assertThat(root.get("event_id").asLong()).isEqualTo(42L);
        assertThat(root.get("event_type").asText()).isEqualTo("ADD_PARTITION");
        assertThat(root.get("database").asText()).isEqualTo("sales");
        assertThat(root.get("table").asText()).isEqualTo("orders");
        assertThat(root.get("partition_spec").asText()).isEqualTo("dt=2026-04-16");

        // Only OK completions made it into files[]
        JsonNode files = root.get("files");
        assertThat(files.isArray()).isTrue();
        assertThat(files.size()).isEqualTo(2);
        assertThat(files.get(0).get("sha256").asText()).isEqualTo("abc123");
        assertThat(files.get(1).get("sha256").asText()).isEqualTo("def456");
    }

    @Test
    void skipsInformationalEvents() throws Exception {
        HmsEvent insert = new HmsEvent(
                43L, HmsEvent.Type.INSERT,
                "sales", "orders", "dt=2026-04-16",
                "{}", Instant.now());

        sink.replay(insert, List.of());

        assertThat(sink.getEventsWrittenTotal()).isEqualTo(0L);

        try (Stream<Path> walk = Files.walk(tmp)) {
            long fileCount = walk.filter(Files::isRegularFile).count();
            assertThat(fileCount).isZero();
        }
    }

    @Test
    void writesDifferentManifestFilesForSameEventOnRetry() throws Exception {
        HmsEvent event = new HmsEvent(
                44L, HmsEvent.Type.CREATE_TABLE,
                "sales", "orders", null, "{}", Instant.now());

        sink.replay(event, List.of());
        sink.replay(event, List.of());
        sink.replay(event, List.of());

        assertThat(sink.getEventsWrittenTotal()).isEqualTo(3L);

        try (Stream<Path> walk = Files.walk(tmp)) {
            long jsonCount = walk.filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".json"))
                    .count();
            // UUID suffix ensures idempotency via new filenames
            assertThat(jsonCount).isEqualTo(3);
        }
    }

    @Test
    void handlesNullRelatedCopies() throws Exception {
        HmsEvent event = new HmsEvent(
                45L, HmsEvent.Type.ALTER_TABLE,
                "sales", "orders", null, "{\"column_added\":\"new_field\"}", Instant.now());

        sink.replay(event, null);

        assertThat(sink.getEventsWrittenTotal()).isEqualTo(1L);

        // Filter to .json: a file:// FileSystem is a ChecksumFileSystem, so
        // every manifest has a binary .<name>.crc companion.
        Path manifestFile;
        try (Stream<Path> walk = Files.walk(tmp)) {
            manifestFile = walk
                    .filter(Files::isRegularFile)
                    .filter(p -> p.getFileName().toString().endsWith(".json"))
                    .findFirst()
                    .orElseThrow();
        }
        JsonNode root = json.readTree(Files.readAllBytes(manifestFile));
        // With null copies there should be no "files" field at all
        assertThat(root.has("files")).isFalse();
    }
}
