/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.ha;

/**
 * Callback interface invoked when this daemon's HA role changes.
 *
 * <p>Implementations are typically the daemon lifecycle manager, which starts or
 * stops event-consuming components in response to role changes. Callbacks are
 * invoked synchronously on the leader-election thread, so implementations must
 * return quickly and must not block.
 *
 * <p>On {@link #onBecameActive()}: the daemon holds the ZK leader lock. Safe to
 * start event streams, Spark job management, and HMS replay.
 *
 * <p>On {@link #onLostLeadership()}: the daemon has lost the ZK leader lock (due
 * to session expiry, manual resign, or graceful shutdown). All event-consuming
 * components must be stopped immediately. Other daemons should not be assumed to
 * have taken over yet.
 */
public interface LeaderChangeListener {

    void onBecameActive();

    void onLostLeadership();
}
