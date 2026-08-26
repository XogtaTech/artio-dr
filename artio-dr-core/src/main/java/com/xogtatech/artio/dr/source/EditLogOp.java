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

import com.xogtatech.artio.dr.common.HdfsEvent;

/**
 * HDFS edit log opcodes that Artio DR recognizes.
 *
 * <p>The edit log contains many more opcodes than these — encryption zone
 * changes, storage policy updates, erasure coding configuration, XAttr
 * mutations, quota adjustments, etc. Artio DR intentionally recognizes only
 * the structural file-system operations needed for replication and ignores
 * the rest. This is safe because the edit log is protobuf-encoded with
 * forward compatibility: unknown opcodes are skipped cleanly without
 * disrupting parsing of subsequent records.
 *
 * <p>The opcodes listed here have been part of the edit log since Hadoop
 * 0.x and their wire format is effectively frozen. New Hadoop versions add
 * new opcodes; they do not change the format of these foundational ones.
 *
 * <p>Name correspondence (NameNode internal → Artio):
 * <pre>
 *   OP_ADD           → CREATE   (new file, still open for write — not a replication trigger)
 *   OP_CLOSE         → CLOSE    (file finalized — primary replication trigger)
 *   OP_APPEND        → APPEND   (ignored — wait for subsequent OP_CLOSE)
 *   OP_RENAME_OLD    → RENAME   (Hadoop 1.x legacy rename)
 *   OP_RENAME        → RENAME   (modern atomic rename)
 *   OP_DELETE        → UNLINK   (file or directory deletion)
 *   OP_MKDIR         → CREATE   (directory)
 *   OP_SET_PERMISSIONS → METADATA
 *   OP_SET_OWNER     → METADATA
 * </pre>
 *
 * <p>The numeric opcode values below are the stable HDFS public enum values from
 * {@code FSEditLogOpCodes}. We reference them by number here to avoid taking a
 * compile-time dependency on {@code hadoop-hdfs} server internals — the parser
 * reads the single-byte opcode from the stream and compares against these
 * constants.
 */
public enum EditLogOp {

    OP_ADD            ((byte)  0, HdfsEvent.Type.CREATE),
    OP_RENAME_OLD     ((byte)  1, HdfsEvent.Type.RENAME),
    OP_DELETE         ((byte)  2, HdfsEvent.Type.UNLINK),
    OP_MKDIR          ((byte)  3, HdfsEvent.Type.CREATE),
    OP_SET_REPLICATION((byte)  4, HdfsEvent.Type.METADATA),
    OP_SET_PERMISSIONS((byte)  7, HdfsEvent.Type.METADATA),
    OP_SET_OWNER      ((byte)  8, HdfsEvent.Type.METADATA),
    OP_CLOSE          ((byte)  9, HdfsEvent.Type.CLOSE),
    OP_TIMES          ((byte) 13, HdfsEvent.Type.METADATA),
    OP_RENAME         ((byte) 15, HdfsEvent.Type.RENAME),
    OP_TRUNCATE       ((byte) 46, HdfsEvent.Type.TRUNCATE),
    OP_APPEND         ((byte) 47, HdfsEvent.Type.APPEND);

    public final byte code;
    public final HdfsEvent.Type eventType;

    EditLogOp(byte code, HdfsEvent.Type eventType) {
        this.code = code;
        this.eventType = eventType;
    }

    /** Returns the opcode for a given wire byte, or {@code null} if unrecognized. */
    public static EditLogOp fromCode(byte code) {
        for (EditLogOp op : values()) {
            if (op.code == code) return op;
        }
        return null;
    }
}
