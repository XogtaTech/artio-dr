/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.audit;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Minimal bounded-connection holder for the audit subsystem.
 *
 * <p>Rationale for hand-rolled over an external pool library (HikariCP, DBCP2,
 * Tomcat JDBC): audit writes are batched at ~1-second flush intervals with
 * 1-3 concurrent connections at peak. A real pool library's worth of config
 * surface and dependencies is overkill at this load. 80 lines of handwritten
 * code beats a 130KB dependency whose value we don't use.
 *
 * <p>Behaviour:
 * <ul>
 *     <li>Fixed pool size (typically 2: one for flusher, one for health checks)
 *     <li>Borrow blocks up to {@code borrowTimeoutMs}
 *     <li>Return places the connection back in the queue; silently discards
 *         connections that have become invalid (isValid check on return)
 *     <li>No idle timeout, no max lifetime — audit traffic is steady and small,
 *         the database-side idle timeout (if any) will close connections for
 *         us and the borrow path handles reconnection transparently
 * </ul>
 */
public final class ConnectionHolder implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ConnectionHolder.class);

    private final JdbcDriverLoader driverLoader;
    private final int              poolSize;
    private final long             borrowTimeoutMs;
    private final BlockingQueue<Connection> pool;
    private volatile boolean closed = false;

    public ConnectionHolder(JdbcDriverLoader driverLoader, int poolSize, long borrowTimeoutMs) throws Exception {
        this.driverLoader    = driverLoader;
        this.poolSize        = poolSize;
        this.borrowTimeoutMs = borrowTimeoutMs;
        this.pool            = new ArrayBlockingQueue<>(poolSize);
        for (int i = 0; i < poolSize; i++) {
            pool.offer(driverLoader.connect());
        }
    }

    /**
     * Borrow a connection. If the borrowed connection is invalid, it is
     * discarded and a fresh one is constructed. Always returns a live
     * connection or throws.
     */
    public Connection borrow() throws Exception {
        if (closed) throw new IllegalStateException("ConnectionHolder is closed");
        Connection c = pool.poll(borrowTimeoutMs, TimeUnit.MILLISECONDS);
        if (c == null) {
            throw new SQLException("Timed out waiting for a DB connection after " + borrowTimeoutMs + "ms");
        }
        if (!c.isValid(2)) {
            silentClose(c);
            c = driverLoader.connect();
        }
        return c;
    }

    /**
     * Return a connection to the pool. If the connection is invalid, it is
     * closed and a fresh one is placed in the pool instead. Errors during
     * replacement are logged but do not propagate.
     */
    public void returnConnection(Connection c) {
        if (closed || c == null) {
            silentClose(c);
            return;
        }
        try {
            if (!c.isValid(1)) {
                silentClose(c);
                pool.offer(driverLoader.connect());
                return;
            }
            // Rollback any lingering transaction before returning
            if (!c.getAutoCommit()) {
                try { c.rollback(); } catch (SQLException ignore) {}
            }
        } catch (Exception e) {
            silentClose(c);
            try { pool.offer(driverLoader.connect()); }
            catch (Exception rex) { log.warn("Failed to replace broken connection", rex); }
            return;
        }
        pool.offer(c);
    }

    @Override
    public void close() {
        closed = true;
        Connection c;
        while ((c = pool.poll()) != null) {
            silentClose(c);
        }
    }

    private static void silentClose(Connection c) {
        if (c == null) return;
        try { c.close(); } catch (SQLException ignore) {}
    }
}
