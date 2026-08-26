/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.dispatch;

import com.xogtatech.artio.dr.common.CopyTask;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * A path's task sequence is reduced to the work that still has an effect.
 *
 * <p>With a five-minute window a scratch file can be created and removed inside
 * one batch. Dispatching the COPY anyway means reading a source that is already
 * gone: the copy fails, the batch is marked failed, and — because metadata
 * replay is gated on the batch — unrelated metadata for that group is blocked.
 */
class TaskCollapseTest {

    private static final String P = "/warehouse/sales.db/orders/f.dat";
    private static final String Q = "/warehouse/sales.db/orders/g.dat";

    @SuppressWarnings("unchecked")
    private static List<CopyTask> collapse(List<CopyTask> in) throws Exception {
        Method m = SparkCopyDispatcher.class
                .getDeclaredMethod("collapseRedundant", List.class);
        m.setAccessible(true);
        return (List<CopyTask>) m.invoke(null, in);
    }

    private static CopyTask task(long txId, CopyTask.Op op, String path) {
        return new CopyTask(txId, op, path, null, 0L, List.of(),
                "sales.orders", "sales", "orders", null);
    }

    @Test
    void createThenDeleteInOneBatchDropsTheDoomedCopy() throws Exception {
        List<CopyTask> out = collapse(List.of(
                task(1, CopyTask.Op.COPY,   P),
                task(2, CopyTask.Op.DELETE, P)));

        assertThat(out).extracting(CopyTask::getOp).containsExactly(CopyTask.Op.DELETE);
    }

    @Test
    void repeatedOverwritesCollapseToTheNewestCopy() throws Exception {
        // COPY reads the source at execution time, so earlier copies of the same
        // path would each read identical current content.
        List<CopyTask> out = collapse(List.of(
                task(1, CopyTask.Op.COPY, P),
                task(2, CopyTask.Op.COPY, P),
                task(3, CopyTask.Op.COPY, P)));

        assertThat(out).hasSize(1);
        assertThat(out.get(0).getTxId()).isEqualTo(3L);
    }

    @Test
    void deleteThenRecreateKeepsBothInOrder() throws Exception {
        List<CopyTask> out = collapse(List.of(
                task(1, CopyTask.Op.COPY,   P),
                task(2, CopyTask.Op.DELETE, P),
                task(3, CopyTask.Op.COPY,   P)));

        assertThat(out).extracting(CopyTask::getTxId).containsExactly(2L, 3L);
        assertThat(out).extracting(CopyTask::getOp)
                .containsExactly(CopyTask.Op.DELETE, CopyTask.Op.COPY);
    }

    @Test
    void renameSurvivesATerminalDelete() throws Exception {
        // A RENAME also removes its source, which lives under a different
        // routing key and is not represented here. Dropping it would strand
        // that file on DR.
        CopyTask rename = new CopyTask(2, CopyTask.Op.RENAME, Q, P, 0L, List.of(),
                "sales.orders", "sales", "orders", null);
        List<CopyTask> out = collapse(List.of(
                task(1, CopyTask.Op.COPY, P), rename, task(3, CopyTask.Op.DELETE, P)));

        assertThat(out).extracting(CopyTask::getOp)
                .containsExactly(CopyTask.Op.RENAME, CopyTask.Op.DELETE);
    }

    @Test
    void distinctPathsAreCollapsedIndependently() throws Exception {
        List<CopyTask> out = collapse(List.of(
                task(1, CopyTask.Op.COPY,   P),
                task(2, CopyTask.Op.COPY,   Q),
                task(3, CopyTask.Op.DELETE, P)));

        assertThat(out).extracting(CopyTask::getSrcPath, CopyTask::getOp)
                .containsExactly(
                        org.assertj.core.groups.Tuple.tuple(Q, CopyTask.Op.COPY),
                        org.assertj.core.groups.Tuple.tuple(P, CopyTask.Op.DELETE));
    }

    @Test
    void anAlreadyMinimalBatchIsUnchanged() throws Exception {
        List<CopyTask> in = List.of(
                task(1, CopyTask.Op.COPY, P),
                task(2, CopyTask.Op.COPY, Q));
        assertThat(collapse(in)).isEqualTo(in);
    }
}
