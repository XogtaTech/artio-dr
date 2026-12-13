// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.admin;

/**
 * Decouples the admin HTTP server from the daemon lifecycle so that health status
 * can be assembled from multiple sources (state store, leader elector, clock) at
 * request time without the admin server having direct references to each component.
 *
 * <p>The daemon lifecycle provides the implementation at startup.
 */
@FunctionalInterface
public interface HealthProvider {

    HealthCheck snapshot();
}
