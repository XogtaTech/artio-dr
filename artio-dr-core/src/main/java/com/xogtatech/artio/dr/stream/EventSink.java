// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.stream;

import com.xogtatech.artio.dr.common.CorrelatedEvent;

/**
 * Destination for correlated events leaving the event correlator.
 *
 * <p>In Drop 3, the delay buffer implements this interface. In tests, a recording
 * sink captures emissions for assertions. This indirection keeps the stream and
 * correlator components free of downstream dependencies.
 *
 * <p>Implementations must be thread-safe — the correlator's emitter thread calls
 * {@link #accept(CorrelatedEvent)} directly from its polling loop.
 */
@FunctionalInterface
public interface EventSink {

    void accept(CorrelatedEvent event);
}
