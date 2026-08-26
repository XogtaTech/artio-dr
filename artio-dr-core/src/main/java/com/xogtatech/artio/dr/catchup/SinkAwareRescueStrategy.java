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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Rescue strategy router for mixed sink fleets.
 *
 * <p>DistCp is a native Hadoop utility: it mutates the target in place and
 * knows nothing about Artio's WORM semantics — against an
 * immutability-protected target it would attempt overwrites (rejected by
 * the store policy) and would write nothing to the WORM journal. DistCp is
 * therefore valid ONLY for OVERWRITE-mode sinks.
 *
 * <p>WORM sinks are rescued by re-running the FSImage seeding strategy:
 * seeding synthesizes CLOSE events through the NORMAL dispatch pipeline,
 * so tasks arrive at the WORM sink and receive correct write-once
 * semantics (generation suffixes) and journal entries for free. Operators
 * should enable {@code artio.dr.sink.wormReseedSkipSameLength=true} on the
 * WORM sink for the duration of the reseed so unchanged files don't gain
 * duplicate generations.
 *
 * <p>Execution order: DistCp first (fast target-side delta for the mirror),
 * then seed replay (feeds every sink, including WORM). The returned result
 * is the seed replay's — its watermark anchoring covers both.
 */
public final class SinkAwareRescueStrategy implements CatchupStrategy {

    private static final Logger log = LoggerFactory.getLogger(SinkAwareRescueStrategy.class);

    private final CatchupStrategy distcpRescue;   // nullable when no OVERWRITE sinks
    private final CatchupStrategy seedReplay;     // required when WORM sinks exist
    private final boolean hasWormSinks;
    private final boolean hasOverwriteSinks;

    public SinkAwareRescueStrategy(CatchupStrategy distcpRescue,
                                   CatchupStrategy seedReplay,
                                   boolean hasWormSinks,
                                   boolean hasOverwriteSinks) {
        this.distcpRescue      = distcpRescue;
        this.seedReplay        = seedReplay;
        this.hasWormSinks      = hasWormSinks;
        this.hasOverwriteSinks = hasOverwriteSinks;
    }

    @Override
    public String name() { return "SinkAwareRescueStrategy"; }

    @Override
    public Result execute(com.xogtatech.artio.dr.common.Watermarks start,
                          CatchupEventEmitter emitter) throws Exception {
        Result last = null;

        if (hasOverwriteSinks && distcpRescue != null) {
            log.warn("Rescue phase 1/{}: DistCp for OVERWRITE-mode sinks",
                     hasWormSinks ? "2" : "1");
            last = distcpRescue.execute(start, emitter);
        }

        if (hasWormSinks) {
            if (seedReplay == null) {
                throw new IllegalStateException(
                        "WORM sinks are configured but no seed-replay strategy was provided. " +
                        "WORM targets CANNOT be rescued by DistCp (no generation suffixes, " +
                        "no journal, immutability policies reject in-place writes).");
            }
            log.warn("Rescue phase {}: seed replay through the normal dispatch pipeline " +
                     "for WORM sinks. TIP: set artio.dr.sink.wormReseedSkipSameLength=true " +
                     "on WORM sinks for the duration of this reseed.",
                     hasOverwriteSinks ? "2/2" : "1/1");
            last = seedReplay.execute(start, emitter);
        }

        if (last == null) {
            throw new IllegalStateException("SinkAwareRescueStrategy: no sinks to rescue " +
                    "(neither OVERWRITE nor WORM sinks configured)");
        }
        return last;
    }
}
