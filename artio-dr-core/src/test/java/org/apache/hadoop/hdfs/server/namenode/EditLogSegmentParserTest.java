// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.

/*
 * Same package as ArtioEditLogOpShim: the op builders this test writes with
 * (CloseOp.getInstance, setPath, ...) are package-private in Hadoop.
 */
package org.apache.hadoop.hdfs.server.namenode;

import com.xogtatech.artio.dr.source.EditLogSegmentParser;
import com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.permission.FsPermission;
import org.apache.hadoop.fs.permission.PermissionStatus;
import org.apache.hadoop.hdfs.protocol.Block;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads a finalized edit-log segment that Hadoop's own writer produced, at
 * the Hadoop release on the classpath. The replay-strategy tests feed
 * hand-built records; this one holds the parser and the shim to the on-disk
 * format, so a Hadoop upgrade that changes the layout or the op fields fails
 * here rather than on a NameNode's edits directory.
 */
class EditLogSegmentParserTest {

    @TempDir
    File dir;

    @Test
    void readsTheOpsHadoopWrote() throws Exception {
        FSEditLogOp.OpInstanceCache cache = new FSEditLogOp.OpInstanceCache();
        PermissionStatus perm = PermissionStatus.createImmutable("hive", "hadoop", FsPermission.getDefault());

        FSEditLogOp mkdir = FSEditLogOp.MkdirOp.getInstance(cache)
                .setInodeId(16386L)
                .setPath("/warehouse/sales.db/orders/dt=2026-04-16")
                .setTimestamp(1_000L)
                .setPermissionStatus(perm);
        mkdir.setTransactionId(1L);

        FSEditLogOp.AddOp add = FSEditLogOp.AddOp.getInstance(cache);
        add.setInodeId(16387L)
                .setPath("/warehouse/sales.db/orders/dt=2026-04-16/a.parq")
                .setReplication((short) 3)
                .setModificationTime(2_000L)
                .setAccessTime(2_000L)
                .setBlockSize(128L << 20)
                .setBlocks(new Block[0])
                .setPermissionStatus(perm)
                .setClientName("DFSClient_test")
                .setClientMachine("127.0.0.1")
                .setOverwrite(false)
                .setStoragePolicyId((byte) 0)
                .setErasureCodingPolicyId((byte) 0);
        add.setRpcClientId(new byte[16]);
        add.setRpcCallId(1);
        add.setTransactionId(2L);

        FSEditLogOp.CloseOp close = FSEditLogOp.CloseOp.getInstance(cache);
        close.setInodeId(16387L)
                .setPath("/warehouse/sales.db/orders/dt=2026-04-16/a.parq")
                .setReplication((short) 3)
                .setModificationTime(3_000L)
                .setAccessTime(3_000L)
                .setBlockSize(128L << 20)
                .setBlocks(new Block[] {
                        new Block(1073741825L, 1024L, 1001L),
                        new Block(1073741826L, 512L, 1002L)})
                .setPermissionStatus(perm);
        close.setTransactionId(3L);

        FSEditLogOp rename = FSEditLogOp.RenameOp.getInstance(cache)
                .setSource("/warehouse/sales.db/orders/dt=2026-04-16/a.parq")
                .setDestination("/warehouse/sales.db/orders/dt=2026-04-16/b.parq")
                .setTimestamp(4_000L)
                .setOptions(new org.apache.hadoop.fs.Options.Rename[0]);
        rename.setRpcClientId(new byte[16]);
        rename.setRpcCallId(2);
        rename.setTransactionId(4L);

        FSEditLogOp delete = FSEditLogOp.DeleteOp.getInstance(cache)
                .setPath("/warehouse/sales.db/orders/dt=2026-04-16/b.parq")
                .setTimestamp(5_000L);
        delete.setRpcClientId(new byte[16]);
        delete.setRpcCallId(3);
        delete.setTransactionId(5L);

        File segment = new File(dir, "edits_0000000000000000001-0000000000000000005");
        EditLogFileOutputStream out = new EditLogFileOutputStream(new Configuration(), segment, 4096);
        try {
            out.create(NameNodeLayoutVersion.CURRENT_LAYOUT_VERSION);
            for (FSEditLogOp op : List.of(mkdir, add, close, rename, delete)) {
                out.write(op);
            }
            out.setReadyToFlush();
            out.flushAndSync(true);
        } finally {
            out.close();
        }

        List<EditRecord> records = EditLogSegmentParser.parseFile(segment, 1L, 5L);

        // OP_ADD is read and dropped: the CLOSE carries the copy.
        assertThat(records).extracting(r -> r.txId).containsExactly(1L, 3L, 4L, 5L);
        assertThat(records).extracting(r -> r.opcode).containsExactly(
                FSEditLogOpCodes.OP_MKDIR.getOpCode(),
                FSEditLogOpCodes.OP_CLOSE.getOpCode(),
                FSEditLogOpCodes.OP_RENAME.getOpCode(),
                FSEditLogOpCodes.OP_DELETE.getOpCode());

        assertThat(records.get(0).path).isEqualTo("/warehouse/sales.db/orders/dt=2026-04-16");
        assertThat(records.get(1).path).isEqualTo("/warehouse/sales.db/orders/dt=2026-04-16/a.parq");
        assertThat(records.get(1).fileSize).isEqualTo(1536L);
        assertThat(records.get(2).path).isEqualTo("/warehouse/sales.db/orders/dt=2026-04-16/a.parq");
        assertThat(records.get(2).dstPath).isEqualTo("/warehouse/sales.db/orders/dt=2026-04-16/b.parq");
        assertThat(records.get(3).path).isEqualTo("/warehouse/sales.db/orders/dt=2026-04-16/b.parq");
    }
}
