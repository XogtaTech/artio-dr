// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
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
