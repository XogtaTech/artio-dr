/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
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
