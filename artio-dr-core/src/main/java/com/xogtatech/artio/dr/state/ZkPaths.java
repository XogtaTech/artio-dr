/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.state;

/**
 * ZooKeeper path structure for Artio DR state.
 *
 * <p>All paths are <b>relative</b> to the daemon's configured ZK namespace
 * (e.g. {@code /artio/dr}), which is prepended automatically by Curator. The
 * namespace is operator-configurable and must never be hardcoded.
 *
 * <p>Full ZK tree under the namespace:
 * <pre>
 *   /
 *   ├── leader                        (ephemeral — held by ACTIVE session)
 *   ├── election/
 *   │   └── candidate-N               (ephemeral sequential, one per daemon)
 *   ├── watermarks                    (persistent — Watermarks JSON)
 *   ├── phase                         (persistent — DaemonPhase enum name)
 *   ├── spark/
 *   │   └── appId                     (persistent — current YARN application ID)
 *   ├── acid/
 *   │   └── {database}/{table}        (persistent empty znode — excluded marker)
 *   └── inflight/
 *       └── {batchId}                 (persistent — batch metadata; cleared on completion)
 * </pre>
 */
public final class ZkPaths {

    private ZkPaths() {}

    public static final String LEADER           = "/leader";
    public static final String ELECTION_ROOT    = "/election";
    public static final String WATERMARKS       = "/watermarks";
    public static final String PHASE            = "/phase";
    public static final String SPARK_APP_ID     = "/spark/appId";
    public static final String ACID_ROOT        = "/acid";
    public static final String INFLIGHT_ROOT    = "/inflight";

    public static String acidTable(String database, String table) {
        return ACID_ROOT + "/" + database + "/" + table;
    }

    public static String inflightBatch(String batchId) {
        return INFLIGHT_ROOT + "/" + batchId;
    }
}
