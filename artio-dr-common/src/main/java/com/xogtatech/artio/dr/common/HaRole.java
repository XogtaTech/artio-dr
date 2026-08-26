/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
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
