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
import com.xogtatech.artio.dr.state.ZkPaths;
import org.apache.curator.framework.CuratorFramework;
import org.apache.curator.framework.recipes.leader.LeaderLatch;
import org.apache.curator.framework.recipes.leader.LeaderLatchListener;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Active/Passive leader election using ZooKeeper ephemeral sequential znodes.
 *
 * <p>Built on Curator's {@link LeaderLatch}, which implements the standard
 * "ZooKeeper Recipe" for leader election with the least-sequence-number wins rule
 * and watching-predecessor pattern to avoid herd effect on failover.
 *
 * <p>Split-brain prevention: the ZK leader znode is ephemeral. A network-partitioned
 * active node loses its session (within the configured session timeout), its
 * ephemeral znode is removed by ZK, and only then does the passive detect its watch
 * trigger and acquire leadership. The passive never promotes without successfully
 * acquiring the lock — a watch trigger alone is insufficient.
 *
 * <p>Role callbacks are delivered via {@link LeaderChangeListener}. The listener is
 * invoked on Curator's latch thread; implementations must not block.
 */
public final class LeaderElector implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(LeaderElector.class);

    private final LeaderLatch latch;
    private final AtomicReference<HaRole> role = new AtomicReference<>(HaRole.UNKNOWN);
    private final String participantId;
    private volatile LeaderChangeListener listener;

    public LeaderElector(CuratorFramework curator, String participantId) {
        this.participantId = Objects.requireNonNull(participantId, "participantId");
        // LeaderLatch manages the /election children and the /leader lock itself.
        this.latch = new LeaderLatch(curator, ZkPaths.ELECTION_ROOT, participantId,
                                     LeaderLatch.CloseMode.NOTIFY_LEADER);
        this.latch.addListener(new LatchListener());
    }

    public void setListener(LeaderChangeListener listener) {
        this.listener = listener;
    }

    /** Starts participating in the election. Non-blocking. */
    public void start() throws Exception {
        latch.start();
        log.info("LeaderElector started (participantId={})", participantId);
    }

    /** Blocks until this daemon becomes leader, or returns immediately if already leader. */
    public void awaitLeadership() throws InterruptedException, java.io.EOFException {
        latch.await();
    }

    public HaRole currentRole() {
        return role.get();
    }

    public boolean isLeader() {
        return latch.hasLeadership();
    }

    /**
     * Releases leadership voluntarily and re-enters the election as a follower.
     *
     * <p>Used by the admin API's {@code /admin/resign} endpoint for planned
     * maintenance failover. The passive node will promote within one ZK watch
     * cycle.
     */
    public void resign() throws IOException {
        if (latch.hasLeadership()) {
            log.info("Resigning leadership (planned)");
            latch.close(LeaderLatch.CloseMode.NOTIFY_LEADER);
        }
    }

    @Override
    public void close() {
        try {
            if (latch.getState() == LeaderLatch.State.STARTED) {
                latch.close(LeaderLatch.CloseMode.NOTIFY_LEADER);
            }
        } catch (IOException e) {
            log.warn("Error closing LeaderLatch", e);
        }
    }

    // ── Internal ───────────────────────────────────────────────────────────

    private final class LatchListener implements LeaderLatchListener {
        @Override
        public void isLeader() {
            role.set(HaRole.ACTIVE);
            log.info("=== BECAME ACTIVE ===");
            LeaderChangeListener l = listener;
            if (l != null) {
                try {
                    l.onBecameActive();
                } catch (RuntimeException ex) {
                    log.error("Listener onBecameActive threw; forcing resignation", ex);
                    try { resign(); } catch (IOException ignore) {}
                }
            }
        }

        @Override
        public void notLeader() {
            role.set(HaRole.PASSIVE);
            log.info("=== LOST LEADERSHIP / PASSIVE ===");
            LeaderChangeListener l = listener;
            if (l != null) {
                try {
                    l.onLostLeadership();
                } catch (RuntimeException ex) {
                    log.error("Listener onLostLeadership threw", ex);
                }
            }
        }
    }
}
