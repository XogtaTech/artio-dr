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

import com.xogtatech.artio.dr.common.HaRole;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.CuratorFrameworkFactory;
import org.apache.curator.retry.RetryOneTime;
import org.apache.curator.test.TestingServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Integration tests for {@link LeaderElector} using two Curator clients sharing a
 * {@code TestingServer}, simulating two daemon instances racing for leadership.
 *
 * <p>Note: Awaitility is intentionally kept out of the dependency graph — we poll
 * with plain loops instead so Drop 1 has no extra test libs.
 */
class LeaderElectorTest {

    private TestingServer zk;
    private CuratorFramework cA;
    private CuratorFramework cB;

    @BeforeEach
    void setUp() throws Exception {
        zk = new TestingServer();
        cA = newClient("nodeA");
        cB = newClient("nodeB");
    }

    @AfterEach
    void tearDown() throws Exception {
        if (cA != null) cA.close();
        if (cB != null) cB.close();
        if (zk != null) zk.close();
    }

    @Test
    void firstParticipantBecomesLeader() throws Exception {
        LeaderElector electorA = new LeaderElector(cA, "nodeA");
        CountDownLatch becameActive = new CountDownLatch(1);

        electorA.setListener(new LeaderChangeListener() {
            @Override public void onBecameActive()   { becameActive.countDown(); }
            @Override public void onLostLeadership() {}
        });
        electorA.start();

        assertThat(becameActive.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(electorA.isLeader()).isTrue();
        assertThat(electorA.currentRole()).isEqualTo(HaRole.ACTIVE);

        electorA.close();
    }

    @Test
    void secondParticipantIsPassiveThenPromotesOnFirstClose() throws Exception {
        LeaderElector electorA = new LeaderElector(cA, "nodeA");
        LeaderElector electorB = new LeaderElector(cB, "nodeB");

        CountDownLatch aActive = new CountDownLatch(1);
        CountDownLatch bActive = new CountDownLatch(1);
        AtomicInteger  bNotLeaderCalls = new AtomicInteger();

        electorA.setListener(new LeaderChangeListener() {
            @Override public void onBecameActive()   { aActive.countDown(); }
            @Override public void onLostLeadership() {}
        });
        electorB.setListener(new LeaderChangeListener() {
            @Override public void onBecameActive()   { bActive.countDown(); }
            @Override public void onLostLeadership() { bNotLeaderCalls.incrementAndGet(); }
        });

        electorA.start();
        assertThat(aActive.await(10, TimeUnit.SECONDS)).isTrue();

        electorB.start();
        // B should NOT become leader while A holds leadership
        assertThat(bActive.await(1, TimeUnit.SECONDS)).isFalse();
        assertThat(electorB.isLeader()).isFalse();

        // A resigns — B should promote
        electorA.close();
        assertThat(bActive.await(10, TimeUnit.SECONDS)).isTrue();
        assertThat(electorB.isLeader()).isTrue();

        electorB.close();
    }

    @Test
    void resignRecycledLeaderReleasesLockToOther() throws Exception {
        LeaderElector electorA = new LeaderElector(cA, "nodeA");
        LeaderElector electorB = new LeaderElector(cB, "nodeB");

        CountDownLatch aActive = new CountDownLatch(1);
        CountDownLatch bActive = new CountDownLatch(1);

        electorA.setListener(new LeaderChangeListener() {
            @Override public void onBecameActive()   { aActive.countDown(); }
            @Override public void onLostLeadership() {}
        });
        electorB.setListener(new LeaderChangeListener() {
            @Override public void onBecameActive()   { bActive.countDown(); }
            @Override public void onLostLeadership() {}
        });

        // A is confirmed leader before B joins: starting both back to back and
        // expecting A to win is a race, since leadership goes to whichever
        // registration ZooKeeper sees first.
        electorA.start();
        assertThat(aActive.await(10, TimeUnit.SECONDS)).isTrue();

        electorB.start();

        // Explicit resign — planned maintenance path
        electorA.resign();
        assertThat(bActive.await(10, TimeUnit.SECONDS)).isTrue();

        electorB.close();
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private CuratorFramework newClient(String who) throws Exception {
        CuratorFramework c = CuratorFrameworkFactory.builder()
                .connectString(zk.getConnectString())
                .namespace("artio/dr/test")
                .retryPolicy(new RetryOneTime(100))
                .sessionTimeoutMs(5000)
                .connectionTimeoutMs(3000)
                .build();
        c.start();
        c.blockUntilConnected();
        return c;
    }
}
