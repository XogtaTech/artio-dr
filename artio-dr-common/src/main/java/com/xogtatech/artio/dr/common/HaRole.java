// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

/**
 * High-availability role of an Artio DR daemon instance.
 *
 * <p>At any given time, exactly one daemon across the deployment holds the ACTIVE
 * role. All others are PASSIVE. Role transitions are driven by ZooKeeper leader
 * election; see {@code com.xogtatech.artio.dr.ha.LeaderElector}.
 */
public enum HaRole {

    /** This node holds the ZK leader lock and is processing events. */
    ACTIVE,

    /** This node is a hot standby: connected, warmed, but not consuming events. */
    PASSIVE,

    /** Initial state before first election completes. */
    UNKNOWN
}
