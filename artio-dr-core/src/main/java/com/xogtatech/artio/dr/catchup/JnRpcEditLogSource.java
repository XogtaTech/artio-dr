/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.source.JournalNodeReader.EditRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Advanced-opt-in {@link EditLogByteSource} that reads from JournalNodes
 * directly via {@code QJournalProtocol} RPC.
 *
 * <p><b>USE CASE:</b> operators who do not have a readable Standby NameNode
 * edits directory (no NFS mount, no shared-edits path, no direct access) but
 * do have network reachability and Kerberos credentials valid for JournalNode
 * RPC auth. This is the less-preferred default because:
 *
 * <ul>
 *     <li>{@code QJournalProtocol} is marked
 *         {@code @InterfaceAudience.Private} and {@code @InterfaceStability.Unstable}
 *         in Hadoop. Minor-version Hadoop upgrades may require this class to
 *         be recompiled or reworked. This is a real cost.
 *     <li>The JournalNode's {@code GetJournalEditServlet} restricts the HTTP
 *         download path ({@code /getJournal}) to NameNode and JournalNode
 *         principals by default (see HDFS-16356); daemons with other
 *         principals hit HTTP 403. Sites enabling this source must either
 *         (a) patch the servlet's allow-list, or (b) use the pure-RPC
 *         {@code QJournalProtocol.getEditLogManifest} + streaming download
 *         variant (which avoids the servlet entirely).
 * </ul>
 *
 * <p>Given those caveats, this class exists primarily as an <b>architectural
 * seam</b> — the concrete wire protocol code is in {@code QjmJournalNodeReader}
 * (Drop 2b). When that is completed, this class delegates to its
 * {@code getEditLogManifest} + segment-download methods.
 *
 * <p>For sites without Standby NN access, today, the recommended path is:
 * deploy with Standby NN access granted, even if via a temporary one-off
 * NFS mount, run catch-up, then lock it down again. This avoids the
 * {@code @Private} API exposure.
 */
public final class JnRpcEditLogSource implements EditLogByteSource {

    private static final Logger log = LoggerFactory.getLogger(JnRpcEditLogSource.class);

    private final List<String> jnAddresses;   // e.g. "jn-01:8485"
    private final String       journalId;     // nameservice id

    public JnRpcEditLogSource(List<String> jnAddresses, String journalId) {
        this.jnAddresses = List.copyOf(Objects.requireNonNull(jnAddresses));
        this.journalId   = Objects.requireNonNull(journalId);
        if (jnAddresses.isEmpty()) {
            throw new IllegalArgumentException("JnRpcEditLogSource requires at least one JN address");
        }
        log.warn("JnRpcEditLogSource is an ADVANCED opt-in. It uses Hadoop's @Private " +
                 "QJournalProtocol API. Expect minor-version upgrades to potentially " +
                 "require recompilation. Prefer StandbyNnEditLogSource where operationally possible.");
    }

    @Override
    public List<Segment> manifest(long fromTxId) throws Exception {
        // For JN_RPC mode, we rely on a companion {@link JournalNodeReader}
        // (which Drop 2 wires for live streaming) to expose the
        // {@code getEditLogManifest} RPC. Since the architectural seam is
        // JournalNodeReader, this byte source accepts it as a dependency
        // rather than re-implementing the same QJM plumbing.
        //
        // If the operator did not configure a JournalNodeReader (null),
        // we fall back to an empty manifest — the coordinator will escalate
        // to DistCp rescue, which is the correct behavior when the advanced
        // RPC path is unavailable.
        if (manifestProvider == null) {
            log.warn("JnRpcEditLogSource has no manifestProvider configured. " +
                     "Returning empty manifest; replay will escalate to DistCp rescue. " +
                     "Wire a JournalNodeReader.Factory to enable live QJM catch-up.");
            return java.util.Collections.emptyList();
        }
        return manifestProvider.listSegments(fromTxId);
    }

    @Override
    public List<EditRecord> fetchAndParse(Segment segment) throws Exception {
        // Build a URL to the first JN that has this segment via the
        // /getJournal servlet. If the servlet's allow-list rejects our
        // principal (HDFS-16356), the JN will return HTTP 403 — we surface
        // that as a clear exception pointing the operator at the known fix.
        IOException lastErr = null;
        for (String jn : jnAddresses) {
            java.io.File staged = null;
            try {
                java.net.URL url = buildGetJournalUrl(jn, segment);
                log.info("Fetching segment {} from {}", segment, url);
                staged = downloadToTemp(url);
                return com.xogtatech.artio.dr.source.EditLogSegmentParser.parseFile(
                        staged, segment.firstTxId, segment.lastTxId);
            } catch (IOException e) {
                log.warn("JN {} failed for segment {}: {}", jn, segment, e.getMessage());
                lastErr = e;
            } finally {
                if (staged != null) {
                    //noinspection ResultOfMethodCallIgnored
                    staged.delete();
                }
            }
        }
        throw new IOException(
                "All " + jnAddresses.size() + " JournalNodes failed for segment " + segment +
                ". Likely causes: (a) GetJournalEditServlet's allow-list rejects the daemon " +
                "principal (HDFS-16356) — patch isValidRequestor or switch to " +
                "catchup.editLog.source=STANDBY_NN_DIR; (b) storageInfo mismatch — set " +
                "catchup.jn.storageInfo to the value from a JournalNode's " +
                "current/VERSION file (layoutVersion;namespaceID;clusterID;cTime).",
                lastErr);
    }

    /**
     * Constructs the URL for the JN's {@code /getJournal} servlet.
     *
     * <p>Two requirements this must satisfy on a real cluster:
     * <ul>
     *   <li><b>storageInfo is mandatory.</b> {@code GetJournalEditServlet}
     *       validates it against the journal's own storage info and rejects
     *       requests where it's missing or mismatched. The value has the form
     *       {@code layoutVersion;namespaceID;clusterID;cTime} and is found in
     *       any JournalNode's {@code <jn.dir>/<journalId>/current/VERSION}
     *       file. It is supplied via {@link #setStorageInfo}.</li>
     *   <li><b>Scheme/port follow the cluster's HTTP policy.</b> Operators
     *       supply full URLs ({@code https://jn-01:8481}) when TLS is on;
     *       bare hostnames default to {@code http://host:8480}.</li>
     * </ul>
     */
    private java.net.URL buildGetJournalUrl(String jnAddress, Segment segment) throws IOException {
        String httpEndpoint;
        if (jnAddress.startsWith("http://") || jnAddress.startsWith("https://")) {
            httpEndpoint = jnAddress;
        } else {
            String host = jnAddress.contains(":") ? jnAddress.substring(0, jnAddress.indexOf(':')) : jnAddress;
            httpEndpoint = "http://" + host + ":8480";
        }
        if (storageInfo == null || storageInfo.isBlank()) {
            throw new IOException(
                    "catchup.jn.storageInfo is required for the JN_RPC edit log source. " +
                    "Copy the line 'layoutVersion;namespaceID;clusterID;cTime' composed from " +
                    "a JournalNode's current/VERSION file.");
        }
        String spec = httpEndpoint + "/getJournal?jid=" +
                java.net.URLEncoder.encode(journalId, java.nio.charset.StandardCharsets.UTF_8) +
                "&segmentTxId=" + segment.firstTxId +
                "&storageInfo=" + java.net.URLEncoder.encode(storageInfo, java.nio.charset.StandardCharsets.UTF_8) +
                "&inProgressOk=false";
        return new java.net.URL(spec);
    }

    /**
     * Download the segment over HTTP(S) with SPNEGO when the cluster is
     * Kerberized. Uses Hadoop's {@code URLConnectionFactory}, which layers
     * SPNEGO authentication (via the logged-in UGI from {@code KerberosLogin})
     * and honors {@code ssl-client.xml} for HTTPS trust — the exact same
     * machinery the Standby NameNode itself uses to fetch segments from JNs.
     */
    private java.io.File downloadToTemp(java.net.URL url) throws IOException {
        org.apache.hadoop.hdfs.web.URLConnectionFactory connFactory =
                org.apache.hadoop.hdfs.web.URLConnectionFactory
                        .newDefaultURLConnectionFactory(new org.apache.hadoop.conf.Configuration());
        java.net.URLConnection conn;
        try {
            conn = connFactory.openConnection(url, /* isSpnego */
                    org.apache.hadoop.security.UserGroupInformation.isSecurityEnabled());
        } catch (org.apache.hadoop.security.authentication.client.AuthenticationException e) {
            throw new IOException("SPNEGO authentication failed for " + url, e);
        }
        conn.setConnectTimeout(30_000);
        conn.setReadTimeout(120_000);

        java.io.File dir = new java.io.File("/tmp/artio-dr-staging");
        //noinspection ResultOfMethodCallIgnored
        dir.mkdirs();
        java.io.File tmp = java.io.File.createTempFile("jn-segment-", ".edits", dir);
        try (java.io.InputStream in = conn.getInputStream();
             java.io.FileOutputStream out = new java.io.FileOutputStream(tmp)) {
            byte[] buf = new byte[65536];
            int n;
            while ((n = in.read(buf)) > 0) out.write(buf, 0, n);
        } catch (IOException e) {
            //noinspection ResultOfMethodCallIgnored
            tmp.delete();
            throw e;
        }
        return tmp;
    }

    // ── storageInfo (required for /getJournal) ────────────────────────────

    private volatile String storageInfo;

    /** Set the journal storage info string (layoutVersion;namespaceID;clusterID;cTime). */
    public void setStorageInfo(String storageInfo) {
        this.storageInfo = storageInfo;
    }

    // ── Optional manifest provider ────────────────────────────────────────

    /**
     * Source of segment manifests. The live-streaming {@code QjmJournalNodeReader}
     * (Drop 2) can implement this by exposing its {@code getEditLogManifest}
     * result to catch-up callers. Defaults to null in which case the manifest
     * is empty and catch-up falls through to DistCp.
     */
    public interface ManifestProvider {
        List<Segment> listSegments(long fromTxId) throws Exception;
    }

    private ManifestProvider manifestProvider;

    /** Post-construction injection of the manifest source. */
    public void setManifestProvider(ManifestProvider mp) {
        this.manifestProvider = mp;
    }

    @Override public void close() { /* connections held lazily in the RPC layer; nothing to close here yet */ }

    public List<String> getJnAddresses() { return jnAddresses; }
    public String       getJournalId()    { return journalId; }
}
