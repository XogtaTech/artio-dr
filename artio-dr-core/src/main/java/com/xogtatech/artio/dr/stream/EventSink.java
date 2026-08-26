/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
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
