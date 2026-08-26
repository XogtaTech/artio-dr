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

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.HmsEvent;

import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Dry-run metadata sink. Counts invocations but does not persist anything.
 *
 * <p>Used by the daemon when no metadata sinks are configured, and by tests
 * that want to verify the number of metadata replay calls without inspecting
 * any persisted state.
 */
public final class NoOpMetadataSink implements MetadataSink {

    private final String   name;
    private final AtomicLong replays = new AtomicLong();

    public NoOpMetadataSink(String name) {
        this.name = name;
    }

    @Override public Kind   kind() { return Kind.MANIFEST; }  // closest benign kind
    @Override public String name() { return name; }

    @Override
    public void replay(HmsEvent event, List<CopyCompletion> relatedCopies) {
        replays.incrementAndGet();
    }

    @Override public void close() { /* nothing */ }

    public long getReplaysTotal() { return replays.get(); }
}
