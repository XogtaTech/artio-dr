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

import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.net.URI;
import java.util.List;

/**
 * Wire-level reader for HDFS edit log segments from QJM JournalNodes.
 *
 * <p>This interface abstracts the {@link EditLogEventSource} from the specific
 * QJournalProtocol interaction pattern so we can:
 * <ul>
 *     <li>Unit-test the daemon-level logic with a mock reader
 *     <li>Evolve the wire protocol handling independently
 *     <li>Potentially plug in alternative readers (e.g. direct NFS edit log access
 *         on clusters without QJM, though that is not a Drop 2 concern)
 * </ul>
 *
 * <p><b>Contract</b>:
 * <ul>
 *     <li>{@link #open(long)} establishes a read position at the supplied txId.
 *         If the txId is older than JournalNode retention, throws
 *         {@link TxIdOutOfRetentionException}.
 *     <li>{@link #nextRecord(long)} returns the next edit log record, or null
 *         if the read reached the tail within the timeout. Records are returned
 *         in strict ascending txId order.
 *     <li>Segment rolls are transparent — the reader internally transitions from
 *         a finalized segment to the next segment or to the in-progress segment.
 *     <li>{@link #reconnect()} re-establishes the session after a JN failure,
 *         typically failing over to an alternate JN from the configured list.
 * </ul>
 */
public interface JournalNodeReader extends AutoCloseable {

    /**
     * Represents the minimum field set we extract from an edit log record.
     * This is a deliberately narrow projection — the edit log contains many
     * more fields per record, but Artio DR needs only these.
     */
    final class EditRecord {
        public final long    txId;
        public final byte    opcode;
        public final String  path;
        public final String  dstPath;   // RENAME only
        public final long    fileSize;  // CLOSE only; -1 otherwise
        public final long    mtimeMs;   // source mutation timestamp; 0 if unknown

        public EditRecord(long txId, byte opcode, String path,
                          String dstPath, long fileSize, long mtimeMs) {
            this.txId     = txId;
            this.opcode   = opcode;
            this.path     = path;
            this.dstPath  = dstPath;
            this.fileSize = fileSize;
            this.mtimeMs  = mtimeMs;
        }
    }

    /** Thrown when the requested txId has aged out of JournalNode retention. */
    class TxIdOutOfRetentionException extends IOException {
        public final long requestedTxId;
        public final long currentMinTxId;
        public TxIdOutOfRetentionException(long requestedTxId, long currentMinTxId) {
            super("Requested txId " + requestedTxId
                + " older than JournalNode retention (min available=" + currentMinTxId + ")");
            this.requestedTxId  = requestedTxId;
            this.currentMinTxId = currentMinTxId;
        }
    }

    /** Position the reader at the supplied starting txId. */
    void open(long startTxId) throws IOException;

    /**
     * Fetches the next edit log record, blocking up to {@code timeoutMs}.
     * Returns null on timeout. Records are in strict ascending txId order.
     */
    EditRecord nextRecord(long timeoutMs) throws IOException, InterruptedException;

    /** Re-establish the session after a connection failure, failing over JNs as needed. */
    void reconnect() throws IOException;

    @Override
    void close() throws Exception;

    // ── Factory ────────────────────────────────────────────────────────────

    /**
     * Factory for {@link JournalNodeReader} instances. Kept separate so tests
     * can inject mock readers without the daemon needing knowledge of Hadoop's
     * QuorumJournalManager construction.
     */
    @FunctionalInterface
    interface Factory {
        JournalNodeReader create(List<URI> journalNodes,
                                 String nameServiceId,
                                 Configuration conf) throws IOException;
    }
}
