// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.dispatch;

import com.xogtatech.artio.dr.daemon.ActiveComponent;
import org.apache.spark.SparkConf;
import org.apache.spark.api.java.JavaSparkContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Owns the bounded-window {@link JavaSparkContext} used by the {@link SparkCopyDispatcher}.
 *
 * <p>One SparkContext runs for {@code windowMs} (default 30 minutes). At window
 * boundary: {@code sc.stop()} cleanly, then construct a new context. From YARN's
 * perspective it sees a sequence of well-behaved short applications — YARN
 * never needs to kill us.
 *
 * <p>The daemon's dispatcher calls {@link #get()} to obtain the current context.
 * If the context is mid-restart, {@code get()} blocks briefly until the new
 * context is ready. In practice this window is under a second.
 *
 * <p><b>Scope for Drop 5b</b>: the infrastructure — bounded window, clean
 * restart, state-store tracking of YARN appId — is fully implemented. Actual
 * SparkContext construction uses the standard Spark API; the config properties
 * (master, deploy mode, queue, executor count) are passed in at construction.
 *
 * <p><b>Client-mode driver</b>: the SparkContext is created in the daemon JVM.
 * This means the edge-node daemon becomes the Spark driver. Failover loses
 * in-flight batches (tracked via {@link com.xogtatech.artio.dr.state.StateStore#markInflight});
 * the new active daemon reconciles them via the orphan recovery path.
 */
public final class SparkContextHolder implements ActiveComponent {

    private static final Logger log = LoggerFactory.getLogger(SparkContextHolder.class);

    private final String              appNameBase;
    private final String              master;          // e.g. "yarn" or "local[*]"
    private final String              deployMode;      // "client"
    private final long                windowMs;
    private final Map<String, String> sparkConfProps;

    private final AtomicBoolean running = new AtomicBoolean(false);
    private volatile JavaSparkContext current;
    private Thread rotator;

    public SparkContextHolder(
            String              appNameBase,
            String              master,
            String              deployMode,
            long                windowMs,
            Map<String, String> sparkConfProps) {
        this.appNameBase    = Objects.requireNonNull(appNameBase);
        this.master         = Objects.requireNonNull(master);
        this.deployMode     = Objects.requireNonNull(deployMode);
        this.windowMs       = windowMs;
        this.sparkConfProps = Map.copyOf(Objects.requireNonNullElse(sparkConfProps, Map.of()));
    }

    @Override
    public String name() { return "SparkContextHolder"; }

    @Override
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) return;
        if (master == null || master.isEmpty() || "none".equalsIgnoreCase(master)) {
            log.info("SparkContextHolder started in no-op mode (master='{}'). " +
                     "The daemon will process events through the delay buffer but " +
                     "will not submit any Spark jobs — use this for control-plane " +
                     "integration testing only.", master);
            return;
        }
        current = buildContext();
        rotator = new Thread(this::rotateLoop, "artio-dr-spark-rotator");
        rotator.setDaemon(true);
        rotator.start();
        log.info("SparkContextHolder started; first window is {}ms", windowMs);
    }

    @Override
    public synchronized void stop() {
        if (!running.compareAndSet(true, false)) return;
        if (rotator != null) {
            rotator.interrupt();
            try { rotator.join(TimeUnit.SECONDS.toMillis(5)); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        if (current != null) {
            try { current.stop(); } catch (RuntimeException ignore) {}
            current = null;
        }
        log.info("SparkContextHolder stopped");
    }

    /** Current SparkContext. Never returns null while the holder is running. */
    public JavaSparkContext get() {
        JavaSparkContext c = current;
        if (c == null) {
            throw new IllegalStateException("SparkContextHolder is not running");
        }
        return c;
    }

    // ── Rotator loop ───────────────────────────────────────────────────────

    /**
     * Job/rotation coordination. Dispatchers hold the read lock for the
     * duration of every Spark job; rotation takes the write lock, so a
     * rotation can only begin at a batch boundary — it never sc.stop()s a
     * context with a job in flight. If jobs are continuously busy, rotation
     * waits (bounded) and retries on the next tick; a stretched window is
     * benign, a killed batch is not.
     */
    private final java.util.concurrent.locks.ReentrantReadWriteLock jobLock =
            new java.util.concurrent.locks.ReentrantReadWriteLock(true);

    /** Called by the dispatcher before submitting a Spark job. Pair with {@link #endJob()}. */
    public void beginJob() {
        jobLock.readLock().lock();
    }

    /** Called by the dispatcher in a finally block after the job completes. */
    public void endJob() {
        jobLock.readLock().unlock();
    }

    private void rotateLoop() {
        while (running.get() && !Thread.currentThread().isInterrupted()) {
            try {
                Thread.sleep(windowMs);
                if (!running.get()) return;
                rotateOnce();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                log.error("Rotation failed — current context remains in use until next attempt", e);
            }
        }
    }

    private void rotateOnce() {
        // Wait (bounded) for in-flight jobs to drain. On timeout, skip this
        // rotation — the window stretches until the next tick rather than
        // killing a running batch.
        boolean acquired;
        try {
            acquired = jobLock.writeLock().tryLock(5, java.util.concurrent.TimeUnit.MINUTES);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        if (!acquired) {
            log.warn("SparkContext rotation deferred: a batch has been in flight for 5+ minutes. " +
                     "Window stretches until the next rotation tick.");
            return;
        }
        try {
            synchronized (this) {
                log.info("Rotating SparkContext: stopping current window (no jobs in flight)");
                JavaSparkContext old = current;
                current = null;
                if (old != null) {
                    try { old.stop(); } catch (RuntimeException e) { log.warn("Error stopping old SC", e); }
                }
                current = buildContext();
                log.info("New SparkContext active");
            }
        } finally {
            jobLock.writeLock().unlock();
        }
    }

    private JavaSparkContext buildContext() {
        SparkConf conf = new SparkConf()
                .setAppName(appNameBase + "-" + System.currentTimeMillis())
                .setMaster(master)
                .set("spark.submit.deployMode", deployMode);
        for (Map.Entry<String, String> e : sparkConfProps.entrySet()) {
            conf.set(e.getKey(), e.getValue());
        }
        // Executors run in the cluster's environment, not this process's: carry
        // HTTPS_PROXY and HTTP_PROXY (without credentials) and NO_PROXY to them unless the
        // operator set spark.executorEnv.* already. The copy sinks map them onto
        // the executor JVM and the s3a/gcs connectors there.
        com.xogtatech.artio.dr.common.ProxyEnvironment
                .sparkExecutorConf(com.xogtatech.artio.dr.common.ProxyEnvironment.applyToSystemProperties(),
                        k -> conf.contains(k) ? conf.get(k) : null)
                .forEach(conf::set);
        return new JavaSparkContext(conf);
    }
}
