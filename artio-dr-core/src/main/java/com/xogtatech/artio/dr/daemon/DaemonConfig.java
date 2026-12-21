// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.daemon;

import org.yaml.snakeyaml.Yaml;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable configuration for the Artio DR daemon, loaded from YAML.
 *
 * <p>Configuration is organized into sections mirroring the YAML structure:
 * <ul>
 *     <li>{@code primary} — primary cluster NameNode and HMS URIs
 *     <li>{@code dr}      — DR cluster NameNode and HMS URIs
 *     <li>{@code zk}      — ZooKeeper ensemble and namespace
 *     <li>{@code delay}   — delay buffer window (cluster default + per-database overrides)
 *     <li>{@code spark}   — Spark Streaming copy engine settings
 *     <li>{@code catchup} — catch-up buffer, DistCp, snapshot settings
 *     <li>{@code admin}   — admin HTTP server port, bind address, token file and TLS
 *     <li>{@code metrics} — Prometheus metrics port, bind address, token file and TLS
 * </ul>
 *
 * <p>All sections are required at load time; missing sections fail fast with a
 * {@link ConfigValidationException} rather than silently defaulting — DR configuration
 * is not a place for silent defaults.
 *
 * <p>Namespace note: the ZK namespace and HDFS path prefixes are configurable so the
 * same daemon binary can be deployed against different customer environments with no
 * hardcoded {@code /artio-dr} paths. This matches the Artio suite convention that
 * namespaces must never be hardcoded.
 */
public final class DaemonConfig {

    // ── Primary cluster ────────────────────────────────────────────────────
    private final String primaryNameNodeUri;
    private final String primaryHmsUri;

    // ── DR cluster ─────────────────────────────────────────────────────────
    private final String drNameNodeUri;
    private final String drHmsUri;

    // ── ZooKeeper ──────────────────────────────────────────────────────────
    private final String  zkConnect;
    private final String  zkNamespace;
    private final int     zkSessionTimeoutMs;
    private final int     zkConnectionTimeoutMs;

    // ── HDFS paths for daemon state ────────────────────────────────────────
    private final String  hdfsWorkDir;          // e.g. /artio-dr  (configurable)

    // ── Delay buffer ───────────────────────────────────────────────────────
    private final long    delayWindowMs;
    private final long    delayBatchWindowMs;
    private final Map<String, Long> delayOverridesByDatabase;  // db -> ms

    // ── Correlation ────────────────────────────────────────────────────────
    private final long    correlationWindowMs;

    // ── Checkpointing ──────────────────────────────────────────────────────
    private final int     checkpointIntervalEvents;
    private final long    checkpointIntervalMs;

    // ── Spark streaming ────────────────────────────────────────────────────
    private final long    sparkJobWindowMs;
    private final String  sparkYarnQueue;
    private final int     sparkMaxExecutors;
    private final int     sparkBandwidthMbPerExecutor;
    private final long    sparkResubmitBackoffMs;

    // ── Catch-up ───────────────────────────────────────────────────────────
    private final int     catchupRingBufferMaxEvents;
    private final long    catchupFlushIntervalMs;
    private final long    catchupMaxBufferTxIds;   // hard cap = 1/3 of NameNode edit log retention
    private final String  distcpBandwidthMb;
    private final int     distcpMappers;

    // ── HMS behaviour ──────────────────────────────────────────────────────
    private final AcidAction acidAction;

    // ── Admin + metrics ────────────────────────────────────────────────────
    private final int     adminHttpPort;
    private final String  adminBindAddress;
    private final String  adminToken;
    private final com.xogtatech.artio.dr.security.ListenerSecurity.Tls adminTls;
    private final int     metricsPort;
    private final int     partitionConcurrency;
    private final String  metricsBindAddress;
    private final String  metricsToken;
    private final com.xogtatech.artio.dr.security.ListenerSecurity.Tls metricsTls;

    // ── Spark dispatch ─────────────────────────────────────────────────────
    private final String                                sparkMaster;
    private final String                                sparkDeployMode;
    private final java.util.Map<String, String>         sparkConfProps;

    // ── Sinks (names + copy/metadata specs parsed from YAML) ───────────────
    private final java.util.List<String>                                sinkNames;
    private final java.util.List<java.util.Map<String, String>>         copySinkSpecs;
    private final java.util.List<com.xogtatech.artio.dr.sink.MetadataSinkFactory.SinkSpec> metadataSinkSpecs;

    // ── Preparation-stage path filter (shared across live + catch-up) ──────
    private final com.xogtatech.artio.dr.common.PathFilter pathFilter;

    // ── Kerberos (optional; null = simple auth) ─────────────────────────────
    private final String kerberosPrincipal;
    private final String kerberosKeytab;

    public enum AcidAction {
        /** Log and skip ACID tables. Emit Grafana alert. The only supported mode. */
        SKIP_AND_ALERT
    }

    private DaemonConfig(Builder b) {
        this.primaryNameNodeUri         = requireNonEmpty("primary.nameNodeUri", b.primaryNameNodeUri);
        this.primaryHmsUri              = requireNonEmpty("primary.hmsUri",      b.primaryHmsUri);
        this.drNameNodeUri              = requireNonEmpty("dr.nameNodeUri",      b.drNameNodeUri);
        this.drHmsUri                   = requireNonEmpty("dr.hmsUri",           b.drHmsUri);
        this.zkConnect                  = requireNonEmpty("zk.connect",          b.zkConnect);
        this.zkNamespace                = requireNonEmpty("zk.namespace",        b.zkNamespace);
        this.zkSessionTimeoutMs         = b.zkSessionTimeoutMs;
        this.zkConnectionTimeoutMs      = b.zkConnectionTimeoutMs;
        this.hdfsWorkDir                = requireNonEmpty("hdfs.workDir",        b.hdfsWorkDir);
        this.delayWindowMs              = b.delayWindowMs;
        this.delayBatchWindowMs         = b.delayBatchWindowMs;
        this.delayOverridesByDatabase   = b.delayOverridesByDatabase == null
                                            ? Collections.emptyMap()
                                            : Collections.unmodifiableMap(b.delayOverridesByDatabase);
        this.correlationWindowMs        = b.correlationWindowMs;
        this.checkpointIntervalEvents   = b.checkpointIntervalEvents;
        this.checkpointIntervalMs       = b.checkpointIntervalMs;
        this.sparkJobWindowMs           = b.sparkJobWindowMs;
        this.sparkYarnQueue             = requireNonEmpty("spark.yarnQueue",     b.sparkYarnQueue);
        this.sparkMaxExecutors          = b.sparkMaxExecutors;
        this.sparkBandwidthMbPerExecutor= b.sparkBandwidthMbPerExecutor;
        this.sparkResubmitBackoffMs     = b.sparkResubmitBackoffMs;
        this.catchupRingBufferMaxEvents = b.catchupRingBufferMaxEvents;
        this.catchupFlushIntervalMs     = b.catchupFlushIntervalMs;
        this.catchupMaxBufferTxIds      = b.catchupMaxBufferTxIds;
        this.distcpBandwidthMb          = b.distcpBandwidthMb;
        this.distcpMappers              = b.distcpMappers;
        this.acidAction                 = Objects.requireNonNull(b.acidAction, "acidAction");
        this.adminHttpPort              = b.adminHttpPort;
        this.adminBindAddress           = b.adminBindAddress == null
                                            ? "127.0.0.1" : b.adminBindAddress;
        this.adminToken                 = b.adminToken;
        this.adminTls                   = b.adminTls;
        this.metricsPort                = b.metricsPort;
        this.partitionConcurrency       = b.partitionConcurrency;
        this.metricsBindAddress         = b.metricsBindAddress == null
                                            ? "127.0.0.1" : b.metricsBindAddress;
        this.metricsToken               = b.metricsToken;
        this.metricsTls                 = b.metricsTls;
        this.sinkNames                  = b.sinkNames == null
                                            ? Collections.emptyList()
                                            : List.copyOf(b.sinkNames);
        this.sparkMaster                = b.sparkMaster == null || b.sparkMaster.isBlank()
                                            ? "none" : b.sparkMaster.trim();
        this.sparkDeployMode            = b.sparkDeployMode == null || b.sparkDeployMode.isBlank()
                                            ? "client" : b.sparkDeployMode.trim();
        this.sparkConfProps             = b.sparkConfProps == null
                                            ? Collections.emptyMap()
                                            : Map.copyOf(b.sparkConfProps);
        this.copySinkSpecs              = b.copySinkSpecs == null
                                            ? Collections.emptyList()
                                            : List.copyOf(b.copySinkSpecs);
        this.metadataSinkSpecs          = b.metadataSinkSpecs == null
                                            ? Collections.emptyList()
                                            : List.copyOf(b.metadataSinkSpecs);
        this.pathFilter                 = b.pathFilter == null
                                            ? com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL
                                            : b.pathFilter;
        this.kerberosPrincipal          = b.kerberosPrincipal;
        this.kerberosKeytab             = b.kerberosKeytab;
        this.catchupConfig              = b.catchupConfig;
        this.auditConfig                = b.auditConfig;
        this.hasWormCopySinks           = b.hasWormCopySinks;
        this.hasOverwriteCopySinks      = b.hasOverwriteCopySinks;
        this.vaultClient                = b.vaultClient;
    }

    // ── Loaders ────────────────────────────────────────────────────────────

    public static DaemonConfig loadFromYaml(Path yamlPath) throws IOException {
        try (InputStream in = Files.newInputStream(yamlPath)) {
            return loadFromYaml(in);
        }
    }

    public static DaemonConfig loadFromYaml(InputStream in) {
        return loadFromYaml(in, System.getenv());
    }

    /**
     * {@link #loadFromYaml(InputStream)} against a given environment: the
     * {@code *_BIND} and {@code *_TOKEN_FILE} variables and the
     * {@code ${NAME}} secret placeholders are read from {@code env}.
     */
    @SuppressWarnings("unchecked")
    static DaemonConfig loadFromYaml(InputStream in, Map<String, String> env) {
        Yaml yaml = new Yaml(); // nosemgrep: java.lang.security.use-snakeyaml-constructor.use-snakeyaml-constructor -- SnakeYAML 2.x: the default LoaderOptions refuse global tags, and the file is the operator's own config
        Map<String, Object> root = yaml.load(in);

        // Vault credential resolution — FIRST, before any section is read,
        // so every downstream consumer (sinks, audit, catchup) sees resolved
        // values. The vault: block is bootstrap-only and skipped by the walk.
        com.xogtatech.artio.dr.security.VaultClient vaultClient = null;
        Object artioRaw = root == null ? null : root.get("artio");
        Object drRaw = artioRaw instanceof Map<?, ?> am ? am.get("dr") : null;
        Object vaultRaw = drRaw instanceof Map<?, ?> dm ? dm.get("vault") : null;
        if (vaultRaw instanceof Map<?, ?> vm) {
            try {
                vaultClient = com.xogtatech.artio.dr.security.VaultClient.connect(
                        str2(vm, "addr"),
                        str2(vm, "namespace"),
                        str2(vm, "authMethod"),
                        str2(vm, "roleIdFile"),
                        str2(vm, "secretIdFile"),
                        str2(vm, "tokenFile"));
                new com.xogtatech.artio.dr.security.VaultSecretResolver(vaultClient)
                        .resolveTree(root);
            } catch (java.io.IOException e) {
                if (vaultClient != null) vaultClient.close();
                throw new ConfigValidationException(
                        "Vault credential resolution failed: " + e.getMessage());
            }
        }
        if (root == null) throw new ConfigValidationException("Empty config file");
        // From here every mapping remembers which keys were read, so a key
        // nobody read is refused by name at the end rather than ignored.
        root = (Map<String, Object>) StrictConfigMap.wrap(root);
        if (vaultRaw instanceof Map<?, ?>) {
            // Read above, before the tree was wrapped.
            Object wrappedVault = ((Map<?, ?>) ((Map<?, ?>) root.get("artio")).get("dr")).get("vault");
            ((StrictConfigMap) wrappedVault).markRead(
                    "addr", "namespace", "authMethod", "roleIdFile", "secretIdFile", "tokenFile");
        }

        Map<String, Object> artio = requireSection(root,  "artio");
        Map<String, Object> dr    = requireSection(artio, "dr");

        Map<String, Object> primary  = requireSection(dr, "primary");
        Map<String, Object> drCl     = requireSection(dr, "dr");
        Map<String, Object> zk       = requireSection(dr, "zk");
        Map<String, Object> hdfs     = requireSection(dr, "hdfs");
        Map<String, Object> delay    = requireSection(dr, "delay");
        Map<String, Object> corr     = requireSection(dr, "correlation");
        Map<String, Object> chk      = requireSection(dr, "checkpoint");
        Map<String, Object> spark    = requireSection(dr, "spark");
        Map<String, Object> catchup  = requireSection(dr, "catchup");
        Map<String, Object> distcp   = requireSection(dr, "distcp");
        Map<String, Object> hms      = requireSection(dr, "hms");
        Map<String, Object> admin    = requireSection(dr, "admin");
        Map<String, Object> metrics  = requireSection(dr, "metrics");
        // filter: is optional — absent means allow-all (an exact mirror)
        Object filterRaw             = dr.get("filter");

        Builder b = new Builder();
        b.primaryNameNodeUri         = str(primary, "namenode");
        b.primaryHmsUri              = str(primary, "hms");
        b.drNameNodeUri              = str(drCl,    "namenode");
        b.drHmsUri                   = str(drCl,    "hms");
        b.zkConnect                  = str(zk,      "connect");
        b.zkNamespace                = str(zk,      "namespace");
        b.zkSessionTimeoutMs         = intv(zk,     "sessionTimeoutMs",    15_000);
        b.zkConnectionTimeoutMs      = intv(zk,     "connectionTimeoutMs", 10_000);
        b.hdfsWorkDir                = str(hdfs,    "workDir");
        b.delayWindowMs              = longv(delay, "windowMs",    300_000L);
        // Batching period, distinct from the delay window: the window delays each
        // event individually, this decides how many matured events dispatch
        // together. Defaults to the previous hard-coded 1s, so behaviour is
        // unchanged unless an operator opts in.
        b.delayBatchWindowMs         = longv(delay, "batchWindowMs", 1_000L);
        b.delayOverridesByDatabase   = parseDelayOverrides(delay);
        b.correlationWindowMs        = longv(corr,  "windowMs",    5_000L);
        b.checkpointIntervalEvents   = intv(chk,    "intervalEvents", 100);
        b.checkpointIntervalMs       = longv(chk,   "intervalMs",     1_000L);
        b.sparkJobWindowMs           = longv(spark, "windowMs",    1_800_000L);
        b.sparkYarnQueue             = str(spark,   "yarnQueue");
        b.sparkMaster                = strOr(spark, "master",     "none");
        b.sparkDeployMode            = strOr(spark, "deployMode", "client");
        b.sparkConfProps             = flattenToStringMap(spark.get("conf"));
        b.sparkMaxExecutors          = intv(spark,  "maxExecutors", 50);
        b.sparkBandwidthMbPerExecutor= intv(spark,  "bandwidthMbPerExecutor", 50);
        b.sparkResubmitBackoffMs     = longv(spark, "resubmitBackoffMs", 5_000L);
        b.partitionConcurrency       = intv(spark,  "partitionConcurrency", 4);
        if (b.partitionConcurrency < 1) {
            throw new ConfigValidationException(
                    "spark.partitionConcurrency must be at least 1, not " + b.partitionConcurrency);
        }
        b.catchupRingBufferMaxEvents = intv(catchup,"ringBufferMaxEvents", 100_000);
        b.catchupFlushIntervalMs     = longv(catchup,"flushIntervalMs",    300_000L);
        b.catchupMaxBufferTxIds      = longv(catchup,"maxBufferTxIds",     333_333L);
        b.distcpBandwidthMb          = str(distcp,  "bandwidthMb");
        b.distcpMappers              = intv(distcp, "mappers", 50);
        b.acidAction                 = AcidAction.valueOf(str(hms, "acidAction"));
        b.adminHttpPort              = intv(admin,  "httpPort",    8080);
        Listener adminListener = parseListener(admin, "admin", "the admin API", "ARTIO_DR_ADMIN", env);
        b.adminBindAddress           = adminListener.bindAddress();
        b.adminToken                 = adminListener.token();
        b.adminTls                   = adminListener.tls();
        b.metricsPort                = intv(metrics,"port",        9090);
        Listener metricsListener = parseListener(metrics, "metrics", "the Prometheus metrics endpoint",
                "ARTIO_DR_METRICS", env);
        b.metricsBindAddress         = metricsListener.bindAddress();
        b.metricsToken               = metricsListener.token();
        b.metricsTls                 = metricsListener.tls();

        // Parse optional kerberos: section. Absent = simple auth.
        Object kerbRaw = dr.get("kerberos");
        if (kerbRaw instanceof Map<?, ?> kerbMap) {
            Object p = kerbMap.get("principal");
            Object k = kerbMap.get("keytab");
            b.kerberosPrincipal = p == null ? null : p.toString();
            b.kerberosKeytab    = k == null ? null : k.toString();
        }

        // Parse optional catchup: section (fsimage/editLog/distcp tuning).
        b.catchupConfig = parseCatchup(dr.get("catchup"));
        b.auditConfig = parseAudit(dr.get("audit"), env,
                com.xogtatech.artio.dr.security.SecretEnv.processStrict());

        // Parse optional path filter. Absent/empty = allow-all.
        if (filterRaw instanceof Map<?, ?> filterMap) {
            Object incRaw = filterMap.get("includeGlobs");
            Object excRaw = filterMap.get("excludeGlobs");
            java.util.List<String> inc = asStringList(incRaw);
            java.util.List<String> exc = asStringList(excRaw);
            b.pathFilter = com.xogtatech.artio.dr.common.PathFilter.of(inc, exc);
        }

        // Parse the sinks: list. Each entry has a name + optional copy/metadata
        // blocks. Names feed the copy dispatcher, `copy:` blocks are flattened
        // into string maps for the Spark copy engine (see SparkSinkBridge), and
        // `metadata:` blocks become MetadataSinkFactory specs.
        Object sinksRaw = dr.get("sinks");
        boolean wormSinkSeen = false;
        boolean overwriteSinkSeen = false;
        if (sinksRaw instanceof java.util.List<?> sinksList) {
            java.util.List<String> names = new java.util.ArrayList<>();
            java.util.List<java.util.Map<String, String>> copySpecs =
                    new java.util.ArrayList<>();
            java.util.List<com.xogtatech.artio.dr.sink.MetadataSinkFactory.SinkSpec> metaSpecs =
                    new java.util.ArrayList<>();
            for (Object entry : sinksList) {
                if (!(entry instanceof Map<?, ?> eMap)) continue;
                Object nameObj = eMap.get("name");
                if (nameObj == null) {
                    throw new ConfigValidationException(
                            "Each sink entry must have a `name`");
                }
                String sinkName = nameObj.toString();
                names.add(sinkName);

                Object copyObj = eMap.get("copy");
                if (copyObj instanceof Map<?, ?> copyMap) {
                    Object wm = copyMap.get("hadoop.artio.dr.sink.writeMode");
                    if (wm != null && "WORM".equalsIgnoreCase(wm.toString().trim())) {
                        wormSinkSeen = true;
                        requireWormJournalKey(sinkName, copyMap);
                    } else {
                        overwriteSinkSeen = true;
                    }
                    if (copyMap.get("kind") == null) {
                        throw new ConfigValidationException(
                                "Sink '" + sinkName + "' has a copy block with no `kind`");
                    }
                    // Flatten to a string map: `name` and `kind` are identity,
                    // everything else is passed to the sink verbatim. Values are
                    // stringified because sink options are uniformly textual
                    // (URIs, prefixes, Hadoop conf properties).
                    java.util.Map<String, String> copySpec = new java.util.LinkedHashMap<>();
                    for (java.util.Map.Entry<?, ?> ce : copyMap.entrySet()) {
                        if (ce.getValue() == null) continue;
                        copySpec.put(ce.getKey().toString(), ce.getValue().toString());
                    }
                    copySpec.put("name", sinkName);
                    copySpecs.add(copySpec);
                } else {
                    overwriteSinkSeen = true;
                }

                Object metaObj = eMap.get("metadata");
                if (metaObj instanceof Map<?, ?> metaMap) {
                    Object kindObj = metaMap.get("kind");
                    if (kindObj == null) {
                        throw new ConfigValidationException(
                                "Sink '" + sinkName + "' has a metadata block with no `kind`");
                    }
                    // Everything except `kind` is the option bag
                    @SuppressWarnings({"unchecked", "rawtypes"})
                    java.util.Map<String, Object> opts = new java.util.LinkedHashMap<>();
                    for (java.util.Map.Entry<?, ?> me : metaMap.entrySet()) {
                        if (!"kind".equals(me.getKey())) {
                            opts.put(me.getKey().toString(), me.getValue());
                        }
                    }
                    metaSpecs.add(new com.xogtatech.artio.dr.sink.MetadataSinkFactory.SinkSpec(
                            sinkName, kindObj.toString(), opts));
                }
            }
            b.sinkNames         = names;
            b.copySinkSpecs     = copySpecs;
            b.metadataSinkSpecs = metaSpecs;
            b.hasWormCopySinks      = wormSinkSeen;
            b.hasOverwriteCopySinks = overwriteSinkSeen;
        }

        b.vaultClient = vaultClient;
        try {
            StrictConfigMap.refuseUnknown(root);
        } catch (ConfigValidationException e) {
            if (vaultClient != null) vaultClient.close();
            throw e;
        }
        return b.build();
    }

    // ── Getters ────────────────────────────────────────────────────────────

    public String getPrimaryNameNodeUri()      { return primaryNameNodeUri; }
    public String getPrimaryHmsUri()           { return primaryHmsUri; }
    public String getDrNameNodeUri()           { return drNameNodeUri; }
    public String getDrHmsUri()                { return drHmsUri; }
    public String getZkConnect()               { return zkConnect; }
    public String getZkNamespace()             { return zkNamespace; }
    public int    getZkSessionTimeoutMs()      { return zkSessionTimeoutMs; }
    public int    getZkConnectionTimeoutMs()   { return zkConnectionTimeoutMs; }
    public String getHdfsWorkDir()             { return hdfsWorkDir; }
    public long   getDelayWindowMs()           { return delayWindowMs; }

    /**
     * How long matured events accumulate before dispatch — the batching period.
     * Separate from {@link #getDelayWindowMs()}, which delays each event
     * individually and so does not group them.
     */
    public long   getDelayBatchWindowMs()      { return delayBatchWindowMs; }
    public Map<String, Long> getDelayOverridesByDatabase() { return delayOverridesByDatabase; }
    public long   getCorrelationWindowMs()     { return correlationWindowMs; }
    public int    getCheckpointIntervalEvents(){ return checkpointIntervalEvents; }
    public long   getCheckpointIntervalMs()    { return checkpointIntervalMs; }
    public long   getSparkJobWindowMs()        { return sparkJobWindowMs; }
    public String getSparkYarnQueue()          { return sparkYarnQueue; }
    public int    getSparkMaxExecutors()       { return sparkMaxExecutors; }
    public int    getSparkBandwidthMbPerExecutor() { return sparkBandwidthMbPerExecutor; }
    public long   getSparkResubmitBackoffMs()  { return sparkResubmitBackoffMs; }
    public int    getCatchupRingBufferMaxEvents() { return catchupRingBufferMaxEvents; }
    public long   getCatchupFlushIntervalMs()  { return catchupFlushIntervalMs; }
    public long   getCatchupMaxBufferTxIds()   { return catchupMaxBufferTxIds; }
    public String getDistcpBandwidthMb()       { return distcpBandwidthMb; }
    public int    getDistcpMappers()           { return distcpMappers; }
    public AcidAction getAcidAction()          { return acidAction; }
    public int    getAdminHttpPort()           { return adminHttpPort; }
    public String getAdminBindAddress()        { return adminBindAddress; }
    public String getAdminToken()              { return adminToken; }
    /** The admin listener's TLS, or null for plain http (loopback only). */
    public com.xogtatech.artio.dr.security.ListenerSecurity.Tls getAdminTls() { return adminTls; }
    public int    getMetricsPort()             { return metricsPort; }
    public String getMetricsBindAddress()      { return metricsBindAddress; }
    /** The bearer token scrapers must present, or null for none (loopback or mutual TLS). */
    public String getMetricsToken()            { return metricsToken; }
    /** The metrics listener's TLS, or null for plain http (loopback only). */
    public com.xogtatech.artio.dr.security.ListenerSecurity.Tls getMetricsTls() { return metricsTls; }

    /**
     * Audit subsystem config, parsed from the YAML {@code audit:} section.
     * Absent, or {@code enabled: false}, means disabled: the daemon runs with
     * a no-op writer and touches no database. Enabled, the subsystem connects
     * at startup and validates the schema, failing loud if it is missing.
     */
    public com.xogtatech.artio.dr.audit.AuditConfig getAuditConfig() {
        return auditConfig != null
                ? auditConfig
                : com.xogtatech.artio.dr.audit.AuditConfig.disabled();
    }

    private final com.xogtatech.artio.dr.audit.AuditConfig auditConfig;

    /**
     * Catch-up subsystem config, parsed from the YAML {@code catchup:} section
     * when present; falls back to {@link com.xogtatech.artio.dr.catchup.CatchupConfig#defaults()}
     * otherwise.
     */
    public com.xogtatech.artio.dr.catchup.CatchupConfig getCatchupConfig() {
        return catchupConfig != null
                ? catchupConfig
                : com.xogtatech.artio.dr.catchup.CatchupConfig.defaults();
    }

    private final com.xogtatech.artio.dr.catchup.CatchupConfig catchupConfig;
    /**
     * A WORM copy sink signs its journal with an HMAC key of its own
     * ({@code hadoop.artio.dr.sink.wormJournalHmacKey}, written as a
     * {@code vault:<path>#<field>} placeholder, resolved before this runs). Refused when missing, shorter than
     * {@link com.xogtatech.artio.dr.common.WormJournalChain#MIN_KEY_BYTES}, or
     * equal to any other value of the sink — the storage credentials that write
     * the journal must not also be able to re-sign it. Messages never carry
     * the key.
     */
    private static void requireWormJournalKey(String sinkName, Map<?, ?> copyMap) {
        String prop = "hadoop.artio.dr.sink.wormJournalHmacKey";
        Object raw = copyMap.get(prop);
        String key = raw == null ? "" : raw.toString();
        try {
            com.xogtatech.artio.dr.common.WormJournalChain.validateKey(
                    key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
        } catch (IllegalArgumentException e) {
            throw new ConfigValidationException("Sink '" + sinkName + "' is in WORM mode and needs "
                    + prop + " (from the vault): " + e.getMessage());
        }
        for (Map.Entry<?, ?> e : copyMap.entrySet()) {
            if (!prop.equals(String.valueOf(e.getKey())) && e.getValue() != null
                    && key.equals(e.getValue().toString())) {
                throw new ConfigValidationException("Sink '" + sinkName + "': " + prop
                        + " has the same value as " + e.getKey() + "; the journal key must be a "
                        + "separate secret, or whoever holds the storage credentials can also "
                        + "re-sign the journal");
            }
        }
    }

    private final boolean hasWormCopySinks;
    private final boolean hasOverwriteCopySinks;
    private final com.xogtatech.artio.dr.security.VaultClient vaultClient;

    /**
     * The Vault client used for config resolution, kept alive for token
     * renewal across the daemon's life (a future re-resolution hook at
     * SparkContext rotation reads through it). Null when no vault: block is
     * configured. Closed by DaemonLifecycle on shutdown.
     */
    public com.xogtatech.artio.dr.security.VaultClient getVaultClient() { return vaultClient; }

    /** True if any configured copy sink declares writeMode WORM. */
    public boolean hasWormCopySinks() { return hasWormCopySinks; }

    /** True if any configured copy sink uses default OVERWRITE semantics. */
    public boolean hasOverwriteCopySinks() { return hasOverwriteCopySinks; }

    @SuppressWarnings("unchecked")
    private static com.xogtatech.artio.dr.catchup.CatchupConfig parseCatchup(Object raw) {
        if (!(raw instanceof Map<?, ?> c)) return null;
        com.xogtatech.artio.dr.catchup.CatchupConfig d =
                com.xogtatech.artio.dr.catchup.CatchupConfig.defaults();

        Map<String, Object> fsimage = subMap(c, "fsimage");
        Map<String, Object> editLog = subMap(c, "editLog");
        Map<String, Object> distcp  = subMap(c, "distcp");

        String sourceKindStr = strOr(editLog, "source",
                d.editLogSource.name());
        com.xogtatech.artio.dr.catchup.CatchupConfig.EditLogSourceKind kind =
                com.xogtatech.artio.dr.catchup.CatchupConfig.EditLogSourceKind
                        .valueOf(sourceKindStr.trim().toUpperCase());

        return new com.xogtatech.artio.dr.catchup.CatchupConfig(
                strOr(fsimage, "stagingDir",        d.fsImageStagingDir),
                strListOr(fsimage, "includePaths",  d.fsImageIncludePaths),
                strListOr(fsimage, "excludePaths",  d.fsImageExcludePaths),
                intOr(fsimage, "ingestionMappers",  d.fsImageIngestionMappers),
                kind,
                strOr(editLog, "standbyNameNodeEditsDir", d.standbyNameNodeEditsDir),
                strListOr(editLog, "journalNodes",  d.journalNodeRpcAddresses),
                strOr(editLog, "storageInfo",       d.jnStorageInfo),
                strOr(editLog, "stagingDir",        d.editLogStagingDir),
                intOr(editLog, "segmentsPerBatch",  d.segmentsPerBatch),
                boolOr(distcp, "enabled",           d.distcpEnabled),
                intOr(distcp, "bandwidthMb",        d.distcpBandwidthMb),
                intOr(distcp, "mappers",            d.distcpMappers),
                strListOr(distcp, "extraArgs",      d.distcpExtraArgs));
    }

    /**
     * The {@code audit:} block. Keys and defaults follow
     * {@link com.xogtatech.artio.dr.audit.AuditConfig#disabled()} and the
     * documented example in {@code artio-dr-deploy/config/artio-dr.yaml.example}.
     * An enabled block without a {@code jdbcUrl}, or {@code mode: SEPARATE}
     * without a {@code driverClasspath}, is refused here rather than at the
     * first batch.
     */
    static com.xogtatech.artio.dr.audit.AuditConfig parseAudit(Object raw) {
        return parseAudit(raw, System.getenv(),
                com.xogtatech.artio.dr.security.SecretEnv.processStrict());
    }

    /**
     * {@link #parseAudit(Object)} against a given environment. The password
     * may be written as {@code ${NAME}}: it is read from the file
     * {@code NAME_FILE} names (or from {@code NAME} under the
     * environment-secrets opt-in), never used as the literal text.
     */
    static com.xogtatech.artio.dr.audit.AuditConfig parseAudit(Object raw, Map<String, String> env,
                                                               boolean strictSecrets) {
        com.xogtatech.artio.dr.audit.AuditConfig d =
                com.xogtatech.artio.dr.audit.AuditConfig.disabled();
        if (!(raw instanceof Map<?, ?> a)) return null;
        @SuppressWarnings("unchecked")
        Map<String, Object> audit = (Map<String, Object>) a;
        boolean enabled = boolOr(audit, "enabled", false);
        if (!enabled) {
            // Switched off: its settings may stay written down, but a key that
            // is not one of them is still a mistake.
            StrictConfigMap.known(audit, "mode", "jdbcUrl", "username", "password", "driverClassName",
                    "driverClasspath", "properties", "schema", "poolSize", "borrowTimeoutMs", "queueCapacity",
                    "flushMaxRows", "flushIntervalMs", "inlineFailureThreshold", "spill");
            return null;
        }

        String modeStr = strOr(audit, "mode", d.mode.name()).trim().toUpperCase();
        com.xogtatech.artio.dr.audit.AuditConfig.Mode mode;
        try {
            mode = com.xogtatech.artio.dr.audit.AuditConfig.Mode.valueOf(modeStr);
        } catch (IllegalArgumentException e) {
            throw new ConfigValidationException(
                    "audit.mode must be SHARED_WITH_HMS or SEPARATE, not " + modeStr);
        }
        String jdbcUrl = strOr(audit, "jdbcUrl", null);
        if (jdbcUrl == null || jdbcUrl.isBlank()) {
            throw new ConfigValidationException("audit.enabled is true but audit.jdbcUrl is not set");
        }
        java.util.List<String> driverClasspath =
                strListOr(audit, "driverClasspath", Collections.emptyList());
        if (mode == com.xogtatech.artio.dr.audit.AuditConfig.Mode.SEPARATE && driverClasspath.isEmpty()) {
            throw new ConfigValidationException(
                    "audit.mode SEPARATE needs audit.driverClasspath: the JDBC driver JAR(s) to load");
        }
        java.util.Properties extra = new java.util.Properties();
        extra.putAll(flattenToStringMap(audit.get("properties")));
        Map<String, Object> spill = subMap(audit, "spill");
        Object borrow = audit.get("borrowTimeoutMs");
        Object flush  = audit.get("flushIntervalMs");
        String password;
        try {
            password = com.xogtatech.artio.dr.security.SecretEnv.expand(
                    env, strOr(audit, "password", null), strictSecrets);
        } catch (IOException | IllegalArgumentException e) {
            throw new ConfigValidationException("audit.password: " + e.getMessage(), e);
        }

        return new com.xogtatech.artio.dr.audit.AuditConfig(
                true,
                mode,
                jdbcUrl.trim(),
                strOr(audit, "username", null),
                password,
                strOr(audit, "driverClassName", null),
                driverClasspath,
                extra,
                strOr(audit, "schema", d.schema),
                intOr(audit, "poolSize", d.poolSize),
                borrow == null ? d.borrowTimeoutMs : ((Number) borrow).longValue(),
                intOr(audit, "queueCapacity", d.queueCapacity),
                intOr(audit, "flushMaxRows", d.flushMaxRows),
                flush == null ? d.flushIntervalMs : ((Number) flush).longValue(),
                intOr(audit, "inlineFailureThreshold", d.inlineFailureThreshold),
                boolOr(spill, "enabled", d.spillEnabled),
                strOr(spill, "dir", d.spillDir));
    }

    /** A listener's bind address, bearer token (null for none) and TLS (null for plain http). */
    private record Listener(String bindAddress, String token,
                            com.xogtatech.artio.dr.security.ListenerSecurity.Tls tls) {}

    /**
     * The {@code bindAddress}, {@code tokenFile} and {@code tls} keys of the
     * {@code admin} or {@code metrics} section, under one rule: loopback by
     * default; off loopback, TLS and an authenticated client, or the config
     * is refused.
     *
     * <p>The bind address falls back to {@code <envPrefix>_BIND}, then
     * 127.0.0.1. The token comes from a file, never inline in the yaml (a
     * value there tends to be committed) and never a flag (a flag is in the
     * process list): {@code <envPrefix>_TOKEN_FILE} wins over
     * {@code tokenFile}; the plain {@code <envPrefix>_TOKEN} variable is
     * refused unless the operator opted in (-allow-env-secrets or
     * ARTIO_ALLOW_ENV_SECRETS=1); see SecretEnv.
     */
    private static Listener parseListener(Map<String, Object> section, String name, String what,
                                          String envPrefix, Map<String, String> env) {
        String bind = strOr(section, "bindAddress", null);
        if (bind == null || bind.isBlank()) {
            bind = env.getOrDefault(envPrefix + "_BIND", "127.0.0.1");
        }
        bind = bind.trim();
        String token;
        try {
            token = com.xogtatech.artio.dr.security.SecretEnv.read(env, envPrefix + "_TOKEN",
                    com.xogtatech.artio.dr.security.SecretEnv.processStrict());
            String tokenFile = strOr(section, "tokenFile", null);
            if ((token == null || token.isBlank()) && tokenFile != null && !tokenFile.isBlank()) {
                token = com.xogtatech.artio.dr.security.SecretEnv.readSecretFile(
                        java.nio.file.Path.of(tokenFile.trim()), name + ".tokenFile");
                if (token.isBlank()) {
                    throw new ConfigValidationException(name + ".tokenFile " + tokenFile + " is empty");
                }
            }
        } catch (IOException | IllegalArgumentException e) {
            throw new ConfigValidationException(name + " token: " + e.getMessage(), e);
        }
        token = (token == null || token.isBlank()) ? null : token.trim();
        com.xogtatech.artio.dr.security.ListenerSecurity.Tls tls = parseTls(subMap(section, "tls"), name);
        String exposure = com.xogtatech.artio.dr.security.ListenerSecurity.exposureProblem(
                name, what, envPrefix + "_TOKEN_FILE", bind, token != null, tls);
        if (exposure != null) {
            throw new ConfigValidationException(exposure);
        }
        return new Listener(bind, token, tls);
    }

    /**
     * {@code <section>.tls}: a PKCS#12 key store for the listener and, for
     * mutual TLS, a PKCS#12 trust store. Passwords come from owner-only files.
     */
    private static com.xogtatech.artio.dr.security.ListenerSecurity.Tls parseTls(Map<String, Object> tls,
                                                                                   String section) {
        String keyStore = strOr(tls, "keyStore", null);
        String trustStore = strOr(tls, "trustStore", null);
        String keyStorePasswordFile = strOr(tls, "keyStorePasswordFile", null);
        String trustStorePasswordFile = strOr(tls, "trustStorePasswordFile", null);
        if (keyStore == null || keyStore.isBlank()) {
            if (trustStore != null || keyStorePasswordFile != null || trustStorePasswordFile != null) {
                throw new ConfigValidationException(section + ".tls needs keyStore: mutual TLS is TLS first");
            }
            return null;
        }
        try {
            return new com.xogtatech.artio.dr.security.ListenerSecurity.Tls(
                    java.nio.file.Path.of(keyStore.trim()),
                    password(keyStorePasswordFile, section + ".tls.keyStorePasswordFile"),
                    trustStore == null || trustStore.isBlank() ? null : java.nio.file.Path.of(trustStore.trim()),
                    password(trustStorePasswordFile, section + ".tls.trustStorePasswordFile"));
        } catch (IOException e) {
            throw new ConfigValidationException(e.getMessage(), e);
        }
    }

    private static char[] password(String file, String what) throws IOException {
        if (file == null || file.isBlank()) return null;
        return com.xogtatech.artio.dr.security.SecretEnv.readSecretFile(
                java.nio.file.Path.of(file.trim()), what).toCharArray();
    }

    /** Flatten a YAML map to {@code String -> String}, dropping null values. */
    private static java.util.Map<String, String> flattenToStringMap(Object raw) {
        if (!(raw instanceof Map<?, ?> m)) return Collections.emptyMap();
        java.util.Map<String, String> out = new java.util.LinkedHashMap<>();
        for (java.util.Map.Entry<?, ?> e : m.entrySet()) {
            if (e.getKey() == null || e.getValue() == null) continue;
            out.put(e.getKey().toString(), e.getValue().toString());
        }
        return out;
    }

    private static String str2(Map<?, ?> m, String key) {
        Object v = m.get(key);
        return v == null ? null : v.toString();
    }

    private static Map<String, Object> subMap(Map<?, ?> parent, String key) {
        Object v = parent.get(key);
        //noinspection unchecked
        return v instanceof Map<?, ?> m ? (Map<String, Object>) m : Collections.emptyMap();
    }
    private static String strOr(Map<String, Object> m, String key, String dflt) {
        Object v = m.get(key);
        return v == null ? dflt : v.toString();
    }
    private static int intOr(Map<String, Object> m, String key, int dflt) {
        Object v = m.get(key);
        return v == null ? dflt : ((Number) v).intValue();
    }
    private static boolean boolOr(Map<String, Object> m, String key, boolean dflt) {
        Object v = m.get(key);
        return v == null ? dflt : Boolean.parseBoolean(v.toString());
    }
    private static java.util.List<String> strListOr(Map<String, Object> m, String key,
                                                    java.util.List<String> dflt) {
        Object v = m.get(key);
        return v == null ? dflt : asStringList(v);
    }

    // ── Dispatch wiring ───────────────────────────────────────────────────

    /**
     * Spark master, from {@code spark.master}. Typically {@code yarn} in
     * production, {@code local[*]} for a single-node harness, or {@code none}
     * to disable Spark submission entirely (control-plane-only mode, for
     * integration testing or operators who want audit-only observability).
     * Defaults to {@code none} — operators explicitly enable Spark in YAML.
     */
    public String getSparkMaster() { return sparkMaster; }

    /**
     * Spark deploy mode, from {@code spark.deployMode}. Defaults to
     * {@code client} — the daemon owns the driver.
     */
    public String getSparkDeployMode() { return sparkDeployMode; }

    /**
     * SparkConf properties: the queue and executor ceiling derived from the
     * config above, plus any verbatim pass-through under {@code spark.conf}.
     * Explicit {@code spark.conf} entries win over the derived ones.
     */
    public java.util.Map<String, String> getSparkConfProps() {
        java.util.Map<String, String> m = new java.util.HashMap<>();
        if (sparkYarnQueue != null && !sparkYarnQueue.isEmpty()) {
            m.put("spark.yarn.queue", sparkYarnQueue);
        }
        m.put("spark.dynamicAllocation.maxExecutors", String.valueOf(sparkMaxExecutors));
        m.putAll(sparkConfProps);
        return m;
    }

    /**
     * Names of configured sinks, parsed from the YAML {@code sinks:} list.
     * Empty default means the dispatcher records BatchOutcomes without
     * executing copies — useful for control-plane integration testing.
     */
    public java.util.List<String> getSinkNames() {
        return sinkNames;
    }

    /**
     * Metadata sink specs parsed from the {@code metadata:} block of each
     * entry in {@code sinks:}. Empty if no metadata sinks configured.
     */
    public java.util.List<com.xogtatech.artio.dr.sink.MetadataSinkFactory.SinkSpec>
            getMetadataSinkSpecs() {
        return metadataSinkSpecs;
    }

    /**
     * Preparation-stage path filter applied uniformly to every event source
     * (live Inotify, live HMS, FSImage seed, edit-log replay). Defaults to
     * {@link com.xogtatech.artio.dr.common.PathFilter#ALLOW_ALL} when the
     * {@code filter:} YAML section is absent.
     */
    public com.xogtatech.artio.dr.common.PathFilter getPathFilter() {
        return pathFilter;
    }

    /** Kerberos principal, or null for simple-auth deployments. */
    public String getKerberosPrincipal() { return kerberosPrincipal; }

    /** Keytab path, or null for simple-auth deployments. */
    public String getKerberosKeytab() { return kerberosKeytab; }

    /**
     * Copy sink specs parsed from the {@code copy:} block of each entry in
     * {@code sinks:}, flattened to string maps carrying {@code name} and
     * {@code kind} alongside the sink's own options. Consumed by
     * {@link com.xogtatech.artio.dr.dispatch.SparkSinkBridge}.
     */
    public java.util.List<java.util.Map<String, String>> getCopySinkSpecs() {
        return copySinkSpecs;
    }

    /**
     * Factory producing per-partition executor functions, built from the
     * configured copy sinks via {@link com.xogtatech.artio.dr.dispatch.SparkSinkBridge}.
     *
     * <p>Returns a factory yielding {@code null} when no copy sinks are
     * configured or {@code artio-dr-spark} is absent from the classpath.
     * {@link com.xogtatech.artio.dr.dispatch.SparkCopyDispatcher} reads that as
     * "no work to dispatch" and records BatchOutcomes without submitting to
     * Spark — the control plane runs end-to-end but moves no bytes.
     */
    public com.xogtatech.artio.dr.dispatch.SparkCopyDispatcher.CopyPartitionFactory getCopyPartitionFactory() {
        java.util.List<java.util.Map<String, String>> specs = copySinkSpecs;
        return concurrency ->
                com.xogtatech.artio.dr.dispatch.SparkSinkBridge.createPartitionFunction(specs, concurrency);
    }

    /** Per-partition thread pool size for the copy executor ({@code spark.partitionConcurrency}). */
    public int getPartitionConcurrency() { return partitionConcurrency; }

    /** Returns the effective delay window for a given source database name. */
    public long delayWindowForDatabase(String databaseName) {
        Long override = delayOverridesByDatabase.get(databaseName);
        return override != null ? override : delayWindowMs;
    }

    // ── YAML parsing helpers ───────────────────────────────────────────────

    @SuppressWarnings("unchecked")
    private static Map<String, Object> requireSection(Map<String, Object> parent, String key) {
        Object v = parent.get(key);
        if (!(v instanceof Map)) {
            throw new ConfigValidationException("Missing or invalid config section: " + key);
        }
        return (Map<String, Object>) v;
    }

    private static String str(Map<String, Object> m, String key) {
        Object v = m.get(key);
        if (v == null) throw new ConfigValidationException("Missing config key: " + key);
        return v.toString();
    }

    private static int intv(Map<String, Object> m, String key, int dflt) {
        Object v = m.get(key);
        if (v == null) return dflt;
        return ((Number) v).intValue();
    }

    private static long longv(Map<String, Object> m, String key, long dflt) {
        Object v = m.get(key);
        if (v == null) return dflt;
        return ((Number) v).longValue();
    }

    private static java.util.List<String> asStringList(Object raw) {
        if (raw == null) return Collections.emptyList();
        if (!(raw instanceof java.util.List<?> list)) {
            throw new ConfigValidationException(
                    "Expected a list of strings, got " + raw.getClass().getSimpleName());
        }
        java.util.List<String> out = new java.util.ArrayList<>(list.size());
        for (Object o : list) {
            if (o != null) out.add(o.toString());
        }
        return out;
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Long> parseDelayOverrides(Map<String, Object> delay) {
        Object v = delay.get("overrides");
        if (!(v instanceof Map)) return Collections.emptyMap();
        Map<String, Object> raw = (Map<String, Object>) v;
        java.util.Map<String, Long> out = new java.util.HashMap<>();
        for (Map.Entry<String, Object> e : raw.entrySet()) {
            out.put(e.getKey(), ((Number) e.getValue()).longValue());
        }
        return out;
    }

    private static String requireNonEmpty(String field, String value) {
        if (value == null || value.isBlank()) {
            throw new ConfigValidationException("Config field must not be empty: " + field);
        }
        return value;
    }

    // ── Builder ────────────────────────────────────────────────────────────

    public static final class Builder {
        public String primaryNameNodeUri;
        public String primaryHmsUri;
        public String drNameNodeUri;
        public String drHmsUri;
        public String zkConnect;
        public String zkNamespace;
        public int    zkSessionTimeoutMs         = 15_000;
        public int    zkConnectionTimeoutMs      = 10_000;
        public String hdfsWorkDir;
        public long   delayWindowMs              = 300_000L;
        public long   delayBatchWindowMs         = 1_000L;
        public Map<String, Long> delayOverridesByDatabase;
        public long   correlationWindowMs        = 5_000L;
        public int    checkpointIntervalEvents   = 100;
        public long   checkpointIntervalMs       = 1_000L;
        public long   sparkJobWindowMs           = 1_800_000L;
        public String sparkYarnQueue;
        public int    sparkMaxExecutors          = 50;
        public int    sparkBandwidthMbPerExecutor= 50;
        public long   sparkResubmitBackoffMs     = 5_000L;
        public int    catchupRingBufferMaxEvents = 100_000;
        public long   catchupFlushIntervalMs     = 300_000L;
        public long   catchupMaxBufferTxIds      = 333_333L;
        public String distcpBandwidthMb;
        public int    distcpMappers              = 50;
        public AcidAction acidAction             = AcidAction.SKIP_AND_ALERT;
        public int    adminHttpPort              = 8080;
        public String adminBindAddress          = "127.0.0.1";
        public String adminToken;
        public com.xogtatech.artio.dr.security.ListenerSecurity.Tls adminTls;
        public int    metricsPort                = 9090;
        public int    partitionConcurrency       = 4;
        public String metricsBindAddress        = "127.0.0.1";
        public String metricsToken;
        public com.xogtatech.artio.dr.security.ListenerSecurity.Tls metricsTls;
        public java.util.List<String> sinkNames;
        public String sparkMaster;
        public String sparkDeployMode;
        public java.util.Map<String, String> sparkConfProps;
        public java.util.List<java.util.Map<String, String>> copySinkSpecs;
        public java.util.List<com.xogtatech.artio.dr.sink.MetadataSinkFactory.SinkSpec> metadataSinkSpecs;
        public com.xogtatech.artio.dr.common.PathFilter pathFilter = com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL;
        public String kerberosPrincipal;
        public String kerberosKeytab;
        public com.xogtatech.artio.dr.catchup.CatchupConfig catchupConfig;
        public com.xogtatech.artio.dr.audit.AuditConfig auditConfig;
        public boolean hasWormCopySinks;
        public boolean hasOverwriteCopySinks = true;
        public com.xogtatech.artio.dr.security.VaultClient vaultClient;

        public DaemonConfig build() {
            return new DaemonConfig(this);
        }
    }
}
