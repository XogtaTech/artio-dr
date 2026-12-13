// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.admin;

import com.xogtatech.artio.dr.common.DaemonPhase;
import com.xogtatech.artio.dr.common.HaRole;

/**
 * Snapshot of daemon health for the {@code /health} endpoint.
 *
 * <p>This is intentionally a simple record of observed state — it does NOT make
 * health decisions. Liveness vs readiness classification is the consumer's
 * responsibility (typically a load balancer or orchestrator). The daemon just
 * reports facts.
 */
public record HealthCheck(
        HaRole       haRole,
        DaemonPhase  phase,
        boolean      zkConnected,
        long         lastHdfsTxId,
        long         lastHmsEventId,
        long         uptimeMillis) {

    public boolean isHealthy() {
        // Minimum requirement for any daemon to be considered healthy: ZK reachable
        // and phase != STOPPING. Role-specific health checks (e.g. active node should
        // have a running Spark job) are expressed via separate metrics.
        return zkConnected && phase != DaemonPhase.STOPPING;
    }
}
