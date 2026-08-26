/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * NOTE ON PACKAGE PLACEMENT: this class deliberately lives in
 * org.apache.hadoop.hdfs.server.namenode because the FSEditLogOp subclasses
 * it reads (AddCloseOp, DeleteOp, MkdirOp, RenameOp, RenameOldOp, TruncateOp)
 * are package-private in Hadoop. Placing a shim in the same package is the
 * standard, least-fragile way to consume them — the alternative (per-field
 * reflection) breaks silently on field renames, while this breaks loudly at
 * compile time against the Hadoop version on the classpath.
 */
package org.apache.hadoop.hdfs.server.namenode;

/**
 * Read-only accessor shim over Hadoop's package-private edit log op types.
 * Consumed exclusively by {@code com.xogtatech.artio.dr.source.EditLogSegmentParser}.
 *
 * <p>Each method returns null / -1 when the field is absent for the given op
 * type. No Hadoop state is mutated. Verified against Hadoop 3.3.x; the
 * accessed fields (path, length, src, dst, blocks) have been stable since 2.x.
 */
public final class ArtioEditLogOpShim {

    private ArtioEditLogOpShim() {}

    /** The op's path, for ADD/CLOSE/DELETE/MKDIR/TRUNCATE ops; null otherwise. */
    public static String path(FSEditLogOp op) {
        if (op instanceof FSEditLogOp.AddCloseOp) return ((FSEditLogOp.AddCloseOp) op).path;
        if (op instanceof FSEditLogOp.DeleteOp)   return ((FSEditLogOp.DeleteOp) op).path;
        if (op instanceof FSEditLogOp.MkdirOp)    return ((FSEditLogOp.MkdirOp) op).path;
        if (op instanceof FSEditLogOp.TruncateOp) return ((FSEditLogOp.TruncateOp) op).src;
        return null;
    }

    /** Rename source; null if not a rename op. */
    public static String renameSrc(FSEditLogOp op) {
        if (op instanceof FSEditLogOp.RenameOp)    return ((FSEditLogOp.RenameOp) op).src;
        if (op instanceof FSEditLogOp.RenameOldOp) return ((FSEditLogOp.RenameOldOp) op).src;
        return null;
    }

    /** Rename destination; null if not a rename op. */
    public static String renameDst(FSEditLogOp op) {
        if (op instanceof FSEditLogOp.RenameOp)    return ((FSEditLogOp.RenameOp) op).dst;
        if (op instanceof FSEditLogOp.RenameOldOp) return ((FSEditLogOp.RenameOldOp) op).dst;
        return null;
    }

    /**
     * Final file length for a CLOSE op, computed as the sum of block sizes.
     * Returns -1 when blocks are unavailable. Block-sum is the portable way
     * to get the closed length — AddCloseOp has no direct length field in
     * any Hadoop 3.x release.
     */
    public static long closeLength(FSEditLogOp op) {
        if (!(op instanceof FSEditLogOp.AddCloseOp)) return -1L;
        org.apache.hadoop.hdfs.protocol.Block[] blocks = ((FSEditLogOp.AddCloseOp) op).blocks;
        if (blocks == null) return -1L;
        long sum = 0;
        for (org.apache.hadoop.hdfs.protocol.Block b : blocks) {
            if (b != null) sum += b.getNumBytes();
        }
        return sum;
    }

    /** New length for a TRUNCATE op; -1 if not a truncate. */
    public static long truncateNewLength(FSEditLogOp op) {
        if (op instanceof FSEditLogOp.TruncateOp) return ((FSEditLogOp.TruncateOp) op).newLength;
        return -1L;
    }
}
