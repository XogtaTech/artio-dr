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

import com.xogtatech.artio.dr.audit.AuditWriter;
import com.xogtatech.artio.dr.common.BatchOutcome;
import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.sink.MetadataSink;
import com.xogtatech.artio.dr.state.StateStore;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;

/** Inert collaborators for dispatcher tests that care only about dispatch behaviour. */
final class DispatchTestDoubles {

    private DispatchTestDoubles() {}

    /** Records every HMS event handed to it. */
    static class RecordingMetadataSink implements MetadataSink {
        final List<HmsEvent> replayed = new CopyOnWriteArrayList<>();
        @Override public Kind kind() { return Kind.MANIFEST; }
        @Override public String name() { return "recording"; }
        @Override public void replay(HmsEvent event, List<CopyCompletion> relatedCopies) throws Exception {
            replayed.add(event);
            onReplay();
        }
        /** Hook for tests that need to hold a batch open inside the dispatcher. */
        void onReplay() throws Exception {}
        @Override public void close() {}
    }

    static final class NoopAuditWriter implements AuditWriter {
        @Override public String name() { return "noop"; }
        @Override public void start() {}
        @Override public void stop() {}
        @Override public void write(BatchOutcome outcome) {}
        @Override public long getQueueDepth() { return 0; }
        @Override public long getRowsWrittenTotal() { return 0; }
        @Override public long getRowsDroppedTotal() { return 0; }
        @Override public long getFlushFailuresTotal() { return 0; }
        @Override public long getLastSuccessfulFlushEpochMs() { return 0; }
        @Override public boolean isDbHealthy() { return true; }
    }

    static final class NoopStateStore implements StateStore {
        @Override public void start() {}
        @Override public void close() {}
        @Override public Watermarks readWatermarks() { return Watermarks.uninitialized(); }
        @Override public void writeWatermarks(Watermarks w) {}
        @Override public DaemonPhase readPhase() { return DaemonPhase.LIVE; }
        @Override public void writePhase(DaemonPhase phase) {}
        @Override public String readSparkAppId() { return null; }
        @Override public void writeSparkAppId(String appId) {}
        @Override public void clearSparkAppId() {}
        @Override public boolean isAcidExcluded(String database, String table) { return false; }
        @Override public void markAcidExcluded(String database, String table) {}
        @Override public void markInflight(String b, String p, long f, long l) {}
        @Override public void clearInflight(String batchId) {}
        @Override public Set<String> readInflightBatchIds() { return Set.of(); }
        @Override public int countAcidExcluded() { return 0; }
    }
}
