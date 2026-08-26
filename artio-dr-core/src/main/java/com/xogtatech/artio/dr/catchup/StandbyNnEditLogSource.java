/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Default {@link EditLogByteSource} — reads finalized edit log segment files
 * from the Standby NameNode's {@code current/} directory.
 *
 * <p>Operationally this is the cleanest option: the Standby NameNode already
 * fetches finalized segments from JournalNodes as part of its normal catch-up
 * loop, and persists them to its local {@code dfs.namenode.name.dir/current}.
 * Exposing that directory read-only to the Artio DR daemon gives us
 * complete edit log history without dealing with the JournalNode HTTP servlet's
 * hardcoded {@code isValidRequestor} check, and without using the
 * {@code @Private} {@code QJournalProtocol} RPC.
 *
 * <p><b>Access modes the operator can grant:</b>
 * <ul>
 *     <li>NFS-mount standby NN's local edits dir to the edge node where the
 *         daemon runs; configure as {@code file:///mnt/standby-edits/current}
 *     <li>Configure an HDFS-backed shared edits location (rare but supported);
 *         configure as {@code hdfs://primary-nn/shared-edits/current}
 *     <li>Run the daemon on the standby NN itself (not recommended for HA
 *         reasons but valid if operationally preferred)
 * </ul>
 *
 * <p>The implementation uses Hadoop's {@code FileSystem} abstraction so the
 * daemon doesn't care which of those access modes the operator chose.
 *
 * <p><b>Segment file format:</b> files are named
 * {@code edits_NNNNNNNNNNNNNNNNNNN-MMMMMMMMMMMMMMMMMMM}, where NNNNN is the
 * first txId and MMMMM is the last txId of the segment. This naming has been
 * stable since Hadoop 2.x.
 *
 * <p>Segment parsing is delegated to {@code FSEditLogLoader} / {@code EditLogFileInputStream}
 * wrapped by the existing {@code QjmJournalNodeReader} plumbing in the source
 * package. Drop 2b completes the actual parser integration; until then this
 * class's {@link #fetchAndParse} throws an informative
 * {@link UnsupportedOperationException} with guidance.
 */
public final class StandbyNnEditLogSource implements EditLogByteSource {

    private static final Logger log = LoggerFactory.getLogger(StandbyNnEditLogSource.class);

    /** {@code edits_NNNN-MMMM} — finalized segments only; in-progress segments skipped. */
    private static final Pattern FINALIZED_SEGMENT_PATTERN =
            Pattern.compile("^edits_(\\d+)-(\\d+)$");

    private final URI      editsDirUri;
    private final FileSystem fs;

    public StandbyNnEditLogSource(URI editsDirUri) throws IOException {
        this.editsDirUri = Objects.requireNonNull(editsDirUri);
        this.fs = FileSystem.get(editsDirUri, new Configuration());
        log.info("StandbyNnEditLogSource bound to {}", editsDirUri);
    }

    @Override
    public List<Segment> manifest(long fromTxId) throws Exception {
        Path editsDir = new Path(editsDirUri);
        if (!fs.exists(editsDir)) {
            throw new IllegalStateException(
                    "Configured standby NN edits directory does not exist: " + editsDirUri +
                    ". Verify the operator has granted access (NFS mount, HDFS path, " +
                    "or shared-edits location) and the path is correct.");
        }

        FileStatus[] files = fs.listStatus(editsDir);
        List<Segment> segments = new ArrayList<>();
        for (FileStatus f : files) {
            if (!f.isFile()) continue;
            String name = f.getPath().getName();
            Matcher m = FINALIZED_SEGMENT_PATTERN.matcher(name);
            if (!m.matches()) continue;

            long firstTxId = Long.parseLong(m.group(1));
            long lastTxId  = Long.parseLong(m.group(2));

            // Skip segments that are fully below our watermark
            if (lastTxId <= fromTxId) continue;

            segments.add(new Segment(firstTxId, lastTxId, f.getPath().toString()));
        }

        segments.sort((a, b) -> Long.compare(a.firstTxId, b.firstTxId));
        log.info("Standby NN manifest: {} segments covering txIds >= {}", segments.size(), fromTxId);
        return segments;
    }

    @Override
    public List<EditRecord> fetchAndParse(Segment segment) throws Exception {
        Path segmentPath = new Path(segment.locator);
        if (!fs.exists(segmentPath)) {
            throw new IllegalStateException("Segment file disappeared between manifest and fetch: "
                    + segmentPath);
        }

        log.info("Parsing segment {} ({} txIds)", segmentPath, segment.txCount());

        // Hadoop's EditLogFileInputStream takes a java.io.File. If the segment
        // lives on the local filesystem (NFS mount — the realistic deployment),
        // we convert via Path.toUri().getPath(). For segments on other
        // filesystems (rare), we copy to a local temp file first.
        java.io.File localFile = toLocalFile(segmentPath);
        try {
            return com.xogtatech.artio.dr.source.EditLogSegmentParser.parseFile(
                    localFile, segment.firstTxId, segment.lastTxId);
        } finally {
            // If we staged to a temp file, clean it up
            if (localFile != null && localFile.getPath().contains("/artio-dr-staging/")) {
                //noinspection ResultOfMethodCallIgnored
                localFile.delete();
            }
        }
    }

    /**
     * Return the segment as a {@link java.io.File}. For local/file:// URIs
     * this is a direct conversion; for remote URIs we stage to a local temp
     * file under {@code /tmp/artio-dr-staging/}.
     */
    private java.io.File toLocalFile(Path segmentPath) throws IOException {
        java.net.URI uri = segmentPath.toUri();
        String scheme = uri.getScheme();
        if (scheme == null || "file".equalsIgnoreCase(scheme)) {
            return new java.io.File(uri.getPath());
        }

        // Remote scheme (hdfs://, s3a://, etc.) — stage locally
        java.io.File stagingDir = new java.io.File("/tmp/artio-dr-staging");
        //noinspection ResultOfMethodCallIgnored
        stagingDir.mkdirs();
        java.io.File tmp = new java.io.File(stagingDir, segmentPath.getName());
        try (org.apache.hadoop.fs.FSDataInputStream in = fs.open(segmentPath);
             java.io.FileOutputStream out = new java.io.FileOutputStream(tmp)) {
            in.getWrappedStream();
            byte[] buf = new byte[65536];
            int n;
            while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
        }
        return tmp;
    }

    @Override public void close() {
        try { fs.close(); } catch (IOException ignored) {}
    }

    /**
     * Test-friendly accessor for the segment pattern. Package-private so the
     * unit test in {@code StandbyNnEditLogSourceTest} can verify our parsing
     * matches actual Hadoop output without bundling fixture files.
     */
    static Pattern segmentPattern() { return FINALIZED_SEGMENT_PATTERN; }
}
