/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.daemon;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.security.SecurityUtil;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Kerberos identity management for the daemon process.
 *
 * <p>The daemon is long-running (weeks/months), so a single login at startup
 * is not enough — Kerberos TGTs expire (typically 10h, renewable up to 7d).
 * This class performs the initial {@code loginUserFromKeytab} and then runs a
 * background thread that calls {@code checkTGTAndReloginFromKeytab()} on an
 * interval. That method is a no-op while the TGT is fresh and re-logs from
 * the keytab when the TGT is within its renewal window, so calling it
 * frequently is cheap and safe.
 *
 * <p>All Hadoop RPC in the daemon (HDFS FileSystem, inotify, HMS Thrift over
 * SASL, JournalNode HTTP with SPNEGO) picks up the logged-in UGI implicitly
 * via {@code UserGroupInformation.getLoginUser()} — no per-call-site changes
 * are needed once this runs before any Hadoop client is constructed.
 *
 * <p><b>Ordering matters:</b> {@link #loginIfConfigured} must be invoked
 * before the first {@code FileSystem.get()}, {@code HdfsAdmin}, or metastore
 * client construction. {@code DaemonLifecycle.start()} calls it first.
 *
 * <p>When Kerberos is not configured (simple-auth cluster, dev environment),
 * this class does nothing.
 */
public final class KerberosLogin implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(KerberosLogin.class);

    /** How often to check whether the TGT needs renewal. */
    private static final long RELOGIN_CHECK_INTERVAL_MINUTES = 5;

    private final ScheduledExecutorService renewer;
    private final boolean active;

    private KerberosLogin(boolean active, ScheduledExecutorService renewer) {
        this.active  = active;
        this.renewer = renewer;
    }

    /**
     * Perform keytab login if a principal is configured, and start the
     * background relogin thread. Returns an inactive instance when principal
     * or keytab are null/empty (simple-auth deployment).
     *
     * @param conf       Hadoop configuration; {@code hadoop.security.authentication}
     *                   is forced to {@code kerberos} when a principal is supplied
     *                   so operators don't need a full core-site.xml on the DR node.
     * @param principal  Kerberos principal, e.g. {@code artio-dr/_HOST@EXAMPLE.COM}.
     *                   The {@code _HOST} token is expanded to the local canonical
     *                   hostname per standard Hadoop convention.
     * @param keytabPath absolute path to the keytab file readable by the daemon user
     */
    public static KerberosLogin loginIfConfigured(Configuration conf,
                                                  String principal,
                                                  String keytabPath) throws IOException {
        if (principal == null || principal.isBlank()
                || keytabPath == null || keytabPath.isBlank()) {
            log.info("Kerberos not configured (no principal/keytab) — running with simple auth");
            return new KerberosLogin(false, null);
        }

        File keytab = new File(keytabPath);
        if (!keytab.isFile() || !keytab.canRead()) {
            throw new IOException("Kerberos keytab not readable: " + keytabPath);
        }

        // Force-secure the conf: on a dedicated DR edge node, operators often
        // don't have the full cluster client config; setting this here makes
        // the keytab config self-sufficient.
        conf.set("hadoop.security.authentication", "kerberos");
        UserGroupInformation.setConfiguration(conf);

        // Expand _HOST and log in
        String resolvedPrincipal = SecurityUtil.getServerPrincipal(principal, (String) null);
        UserGroupInformation.loginUserFromKeytab(resolvedPrincipal, keytabPath);
        UserGroupInformation ugi = UserGroupInformation.getLoginUser();
        log.info("Kerberos login successful: {} (keytab={})", ugi.getUserName(), keytabPath);

        // Background TGT renewal. Daemon thread — never blocks shutdown.
        ScheduledExecutorService renewer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "artio-dr-kerberos-relogin");
            t.setDaemon(true);
            return t;
        });
        renewer.scheduleWithFixedDelay(() -> {
            try {
                UserGroupInformation.getLoginUser().checkTGTAndReloginFromKeytab();
            } catch (Exception e) {
                // Do NOT rethrow — a transient KDC outage must not kill the
                // renewal loop. The TGT stays valid for hours; we retry in 5 min.
                log.warn("Kerberos TGT renewal check failed (will retry): {}", e.getMessage());
            }
        }, RELOGIN_CHECK_INTERVAL_MINUTES, RELOGIN_CHECK_INTERVAL_MINUTES, TimeUnit.MINUTES);

        return new KerberosLogin(true, renewer);
    }

    public boolean isActive() { return active; }

    @Override
    public void close() {
        if (renewer != null) renewer.shutdownNow();
    }
}
