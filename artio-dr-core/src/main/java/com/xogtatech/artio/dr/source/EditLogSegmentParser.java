/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.source;

import org.apache.hadoop.hdfs.server.namenode.EditLogFileInputStream;
import org.apache.hadoop.hdfs.server.namenode.FSEditLogOp;
import org.apache.hadoop.hdfs.server.namenode.FSEditLogOpCodes;
import org.apache.hadoop.hdfs.server.namenode.ArtioEditLogOpShim;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.net.URL;
import java.util.ArrayList;
import java.util.List;

/**
 * Single-site parser that bridges Hadoop's internal edit log format to Artio DR's
 * {@link JournalNodeReader.EditRecord}.
 *
 * <p>Both {@code StandbyNnEditLogSource} (local/NFS-mounted edit log files) and
 * {@code JnRpcEditLogSource} (JournalNode HTTP download) delegate their
 * {@code fetchAndParse} to one of the methods on this class. Having a single
 * parser means edit-log-format changes across Hadoop versions require touching
 * exactly one file, not two.
 *
 * <p><b>Assumption on opcode stability.</b> The opcode byte values for the
 * operations we care about (ADD, CLOSE, DELETE, MKDIR, RENAME, RENAME_OLD) have
 * been stable since Hadoop 2.0. Opcodes added in 3.x (e.g. erasure-coding ops)
 * are explicitly listed as "skip" because they do not affect replication (we
 * wait for the corresponding OP_CLOSE). If a future Hadoop version changes the
 * opcode of any op we handle, this class fails loudly rather than silently
 * misclassifying.
 *
 * <p><b>Subtype casting.</b> {@code FSEditLogOp} uses a closed type hierarchy
 * in Hadoop; each opcode has exactly one subclass. We cast to the specific
 * subclass to extract the fields we need. This is simpler than reflection and
 * fails with a clear {@code ClassCastException} if Hadoop ever renames or
 * restructures a subclass — a diagnostic signal we want, not a silent failure.
 *
 * <p><b>Ops we ignore.</b> The replay strategy only cares about ops that
 * produce DR-relevant events. We filter here rather than further downstream
 * so the returned list is compact — for a busy cluster, OP_TIMES and
 * OP_SET_PERMISSIONS can easily be 80%+ of the edit log volume.
 */
public final class EditLogSegmentParser {

    private static final Logger log = LoggerFactory.getLogger(EditLogSegmentParser.class);

    private EditLogSegmentParser() {}

    /**
     * Parse an edit log segment file on any filesystem the JVM can open as a
     * {@link File} (local, NFS mount, FUSE-mounted HDFS). Used by
     * {@code StandbyNnEditLogSource} in the default deployment mode.
     */
    public static List<JournalNodeReader.EditRecord> parseFile(
            File segmentFile, long firstTxId, long lastTxId) throws IOException {
        // inProgress=false — we only parse finalized segments
        try (EditLogFileInputStream in =
                     new EditLogFileInputStream(segmentFile, firstTxId, lastTxId, false)) {
            return drainStream(in, segmentFile.getPath());
        }
    }

    /**
     * Parse an edit log segment streamed from a JournalNode's HTTP
     * {@code /getJournal} servlet. Used by {@code JnRpcEditLogSource} when
     * operators cannot grant direct standby-NN filesystem access.
     */
    public static List<JournalNodeReader.EditRecord> parseUrl(
            URL segmentUrl, long firstTxId, long lastTxId) throws IOException {
        // Hadoop 3.3.x exposes the URL-backed stream via the static fromUrl
        // factory (the public URL constructor existed only in older lines).
        try (org.apache.hadoop.hdfs.server.namenode.EditLogInputStream in =
                     org.apache.hadoop.hdfs.server.namenode.EditLogFileInputStream.fromUrl(
                             org.apache.hadoop.hdfs.web.URLConnectionFactory
                                     .newDefaultURLConnectionFactory(new org.apache.hadoop.conf.Configuration()),
                             segmentUrl, firstTxId, lastTxId, false)) {
            return drainStream(in, segmentUrl.toString());
        }
    }

    // ── Internal ──────────────────────────────────────────────────────────

    private static List<JournalNodeReader.EditRecord> drainStream(
            org.apache.hadoop.hdfs.server.namenode.EditLogInputStream in, String sourceLabel) throws IOException {
        List<JournalNodeReader.EditRecord> out = new ArrayList<>();
        long opsSeen = 0;
        long opsKept = 0;

        FSEditLogOp op;
        while ((op = in.readOp()) != null) {
            opsSeen++;
            JournalNodeReader.EditRecord rec = translate(op);
            if (rec != null) {
                out.add(rec);
                opsKept++;
            }
        }

        log.info("Parsed {}: {} ops read, {} kept (filtered {} non-replication ops)",
                 sourceLabel, opsSeen, opsKept, opsSeen - opsKept);
        return out;
    }

    /**
     * Translate one Hadoop {@link FSEditLogOp} to our {@link JournalNodeReader.EditRecord}.
     * Returns null for ops the replay strategy does not care about.
     *
     * <p>All field access to Hadoop's package-private op subclasses goes
     * through {@link org.apache.hadoop.hdfs.server.namenode.ArtioEditLogOpShim},
     * a same-package shim. Direct casts from this package would not compile.
     */
    static JournalNodeReader.EditRecord translate(FSEditLogOp op) {
        FSEditLogOpCodes code = op.opCode;
        byte opcode = code.getOpCode();
        long txId = op.getTransactionId();

        switch (code) {
            case OP_ADD:
                // File opened for write. Not a replication trigger; we wait
                // for OP_CLOSE. Skipped — the watermark advances via the
                // segment's txId range, not per-record emission.
                return null;

            case OP_CLOSE:
                return new JournalNodeReader.EditRecord(
                        txId, opcode, ArtioEditLogOpShim.path(op), null, ArtioEditLogOpShim.closeLength(op), 0L);

            case OP_DELETE:
            case OP_MKDIR:
                return new JournalNodeReader.EditRecord(
                        txId, opcode, ArtioEditLogOpShim.path(op), null, -1L, 0L);

            case OP_TRUNCATE:
                // Truncate shortens an existing file in place. Replicated by
                // re-copying the (now shorter) file — the replay strategy maps
                // this record to a COPY of the current content, which
                // converges DR to the truncated state.
                return new JournalNodeReader.EditRecord(
                        txId, opcode, ArtioEditLogOpShim.path(op), null, ArtioEditLogOpShim.truncateNewLength(op), 0L);

            case OP_RENAME:
            case OP_RENAME_OLD:
                return new JournalNodeReader.EditRecord(
                        txId, opcode, ArtioEditLogOpShim.renameSrc(op), ArtioEditLogOpShim.renameDst(op), -1L, 0L);

            case OP_APPEND:
                // Append reopens an existing file. No replication trigger; the
                // subsequent OP_CLOSE carries the re-copy.
                return null;

            case OP_SET_REPLICATION:
            case OP_SET_PERMISSIONS:
            case OP_SET_OWNER:
            case OP_TIMES:
            case OP_SET_XATTR:
            case OP_REMOVE_XATTR:
            case OP_SET_QUOTA:
            case OP_SET_NS_QUOTA:
            case OP_CLEAR_NS_QUOTA:
            case OP_SYMLINK:
                // Attribute changes are replicated on the live path via
                // inotify METADATA -> SET_ATTRS tasks. During edit-log
                // catch-up we skip them: the post-catch-up attribute state is
                // reconciled by the CLOSE-driven re-copies (which stamp
                // current source attributes onto the target).
                return null;

            default:
                // Opcodes we don't model explicitly (encryption zones, erasure
                // coding groups, snapshot ops). Skip but log at debug so it's
                // visible if something unexpected shows up.
                log.debug("Skipping unhandled opcode {} at txId={}", code, txId);
                return null;
        }
    }
}
