// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.state;

import org.apache.curator.test.TestingServer;

import java.util.UUID;

/**
 * The ZooKeeper a ZK test runs against: an in-process {@link TestingServer},
 * or, when the system property {@code artio.zk.connect} names one, a real
 * ensemble (CI's ZooKeeper compatibility job points it at the release
 * Cloudera Base on premises 7.3.1 SP3 ships). On a shared ensemble each instance gets its
 * own namespace, so tests never see each other's nodes.
 */
public final class ZkTestEnsemble implements AutoCloseable {
    private final TestingServer server;
    private final String connectString;
    private final String namespace;

    public ZkTestEnsemble() throws Exception {
        String external = System.getProperty("artio.zk.connect", "").trim();
        if (external.isEmpty()) {
            server = new TestingServer();
            connectString = server.getConnectString();
            namespace = "artio/dr/test";
        } else {
            server = null;
            connectString = external;
            namespace = "artio/dr/test-" + UUID.randomUUID();
        }
    }

    public String getConnectString() { return connectString; }

    public String namespace() { return namespace; }

    @Override
    public void close() throws Exception {
        if (server != null) server.close();
    }
}
