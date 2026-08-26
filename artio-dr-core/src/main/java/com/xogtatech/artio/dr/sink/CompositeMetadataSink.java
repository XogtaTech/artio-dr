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
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Composite {@link MetadataSink} that fans out each event to multiple
 * underlying sinks.
 *
 * <p><b>Use case:</b> a hybrid deployment where HDFS DR runs alongside an S3
 * cold backup — HMS replay AND manifest emission for the same event. Each
 * underlying sink sees the event independently.
 *
 * <p><b>Failure semantics:</b> this composite runs all sinks even if one
 * fails, and aggregates the failures into one exception at the end. Metadata
 * sync is not a hot path — we'd rather complete the other sinks and surface
 * all failures than stop at the first exception.
 *
 * <p><b>Ordering:</b> sinks are invoked in the order registered. No
 * concurrency within a single composite call — the underlying sinks' own
 * I/O contention is light enough at metadata-event rates that the extra
 * concurrency isn't worth the added complexity.
 */
public final class CompositeMetadataSink implements MetadataSink {

    private static final Logger log = LoggerFactory.getLogger(CompositeMetadataSink.class);

    private final String             name;
    private final List<MetadataSink> delegates;

    public CompositeMetadataSink(String name, MetadataSink... delegates) {
        this(name, Arrays.asList(delegates));
    }

    public CompositeMetadataSink(String name, List<MetadataSink> delegates) {
        this.name      = Objects.requireNonNull(name);
        this.delegates = List.copyOf(Objects.requireNonNull(delegates));
        if (this.delegates.isEmpty()) {
            throw new IllegalArgumentException("CompositeMetadataSink requires at least one delegate");
        }
    }

    @Override public Kind   kind() { return Kind.COMPOSITE; }
    @Override public String name() { return name; }

    @Override
    public void replay(HmsEvent event, List<CopyCompletion> relatedCopies) throws Exception {
        List<Throwable> failures = new ArrayList<>();
        for (MetadataSink delegate : delegates) {
            try {
                delegate.replay(event, relatedCopies);
            } catch (Throwable t) {
                log.warn("Metadata sink '{}' failed for event {} — continuing remaining sinks",
                         delegate.name(), event.getEventId(), t);
                failures.add(t);
            }
        }
        if (!failures.isEmpty()) {
            Exception aggregate = new Exception(
                    "One or more delegates in composite '" + name + "' failed (" +
                    failures.size() + " of " + delegates.size() + ")");
            for (Throwable t : failures) aggregate.addSuppressed(t);
            throw aggregate;
        }
    }

    @Override
    public void close() {
        for (MetadataSink s : delegates) {
            try { s.close(); } catch (Exception e) {
                log.warn("Error closing metadata sink '{}'", s.name(), e);
            }
        }
    }

    public List<MetadataSink> delegates() { return delegates; }
}
