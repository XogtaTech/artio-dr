/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.sink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Constructs {@link MetadataSink} instances from flat option maps (the shape
 * YAML parsers naturally produce). Mirrors the {@code CopySinkFactory} pattern
 * used on the Spark side for {@code CopySink}.
 *
 * <p>Supported kinds:
 * <ul>
 *     <li>{@code MANIFEST} — JSON manifest emission to any Hadoop FS
 *     <li>{@code HMS}      — Thrift replay to DR Hive Metastore
 *     <li>{@code GLUE}     — AWS Glue Data Catalog (requires GlueReplayer impl)
 *     <li>{@code NOOP}     — dry-run; counts invocations but does nothing
 * </ul>
 *
 * <p>Multiple sinks can be combined into a {@link CompositeMetadataSink} by
 * the daemon assembly code — the factory itself only builds one sink at a time
 * from a single spec.
 *
 * <p>Fail-loud on unknown kinds: silently defaulting to NOOP for a typo'd
 * config would mean metadata silently stops replicating. The daemon fails to
 * start instead — operator sees the error immediately.
 */
public final class MetadataSinkFactory {

    private static final Logger log = LoggerFactory.getLogger(MetadataSinkFactory.class);

    private MetadataSinkFactory() {}

    /**
     * Build a single {@link MetadataSink} from a spec.
     *
     * @param name    operator-assigned name (from YAML {@code name:} field)
     * @param kind    {@code MANIFEST | HMS | GLUE | NOOP}
     * @param options free-form option map — schema varies per kind; see per-kind documentation
     */
    public static MetadataSink build(String name, String kind, Map<String, Object> options) throws Exception {
        Objects.requireNonNull(name,    "name");
        Objects.requireNonNull(kind,    "kind");
        Objects.requireNonNull(options, "options");

        switch (kind.toUpperCase()) {
            case "MANIFEST": return buildManifest(name, options);
            case "HMS":      return buildHms(name, options);
            case "GLUE":     return buildGlue(name, options);
            case "NOOP":     return new NoOpMetadataSink(name);
            default:
                throw new IllegalArgumentException(
                        "Unknown metadata sink kind '" + kind + "'. " +
                        "Supported: MANIFEST, HMS, GLUE, NOOP.");
        }
    }

    /**
     * Build a composite from a list of specs. If the list has exactly one spec,
     * returns that sink directly (no composite wrapper). If empty, returns a
     * single NOOP sink with a warning.
     */
    public static MetadataSink buildComposite(List<SinkSpec> specs) throws Exception {
        if (specs == null || specs.isEmpty()) {
            log.warn("No metadata sinks configured — defaulting to single NOOP sink. " +
                     "Metadata events will be logged but not persisted anywhere.");
            return new NoOpMetadataSink("default-noop");
        }
        if (specs.size() == 1) {
            SinkSpec one = specs.get(0);
            return build(one.name, one.kind, one.options);
        }
        List<MetadataSink> built = new ArrayList<>(specs.size());
        for (SinkSpec s : specs) built.add(build(s.name, s.kind, s.options));
        return new CompositeMetadataSink("metadata-composite", built);
    }

    // ── Per-kind builders ──────────────────────────────────────────────────

    private static MetadataSink buildManifest(String name, Map<String, Object> options) throws Exception {
        String rootUri = requireStr(options, "manifestPrefix", "rootUri");
        return new ManifestMetadataSink(name, URI.create(rootUri));
    }

    private static MetadataSink buildHms(String name, Map<String, Object> options) {
        String hmsUri = requireStr(options, "hms", "hmsUri", "hmsThriftUri");

        // locationMode: PREFIX (default) rewrites sourcePrefix -> targetPrefix;
        // RELATIVE strips hdfs://<authority> so the DR metastore stores
        // authority-relative locations resolved against its own fs.defaultFS —
        // portable across clusters and immune to nameservice-variant
        // mismatches (hdfs://cluster-a vs cluster-a:8020 vs nameservice1).
        String modeStr = optionalStr(options, "locationMode");
        LocationRewrite rewrite;
        if (modeStr != null && "RELATIVE".equalsIgnoreCase(modeStr.trim())) {
            Object stripRaw = options.get("stripAuthorities");
            java.util.List<String> strip = new java.util.ArrayList<>();
            if (stripRaw instanceof java.util.List<?> l) {
                for (Object o : l) if (o != null) strip.add(o.toString());
            }
            rewrite = LocationRewrite.relative(strip);
        } else {
            rewrite = LocationRewrite.prefix(
                    requireStr(options, "sourcePrefix"),
                    requireStr(options, "targetPrefix"));
        }

        HmsMetadataSink.HmsReplayer replayer = new ThriftHmsReplayer(hmsUri, rewrite);
        return new HmsMetadataSink(name, hmsUri, rewrite, replayer);
    }

    private static MetadataSink buildGlue(String name, Map<String, Object> options) {
        String region       = requireStr(options, "region");
        String catalogId    = optionalStr(options, "catalogId");
        String sourcePrefix = requireStr(options, "sourcePrefix");
        String targetPrefix = requireStr(options, "targetPrefix");

        GlueMetadataSink.GlueReplayer replayer;
        try {
            // Resolve by class name to avoid a hard compile-time dependency on
            // AWS SDK v2 in the artio-dr-core artifact — the SDK is declared
            // as optional in pom.xml so operators without Glue don't pay the
            // dep-bloat cost.
            Class<?> clazz = Class.forName(
                    "com.xogtatech.artio.dr.sink.GlueSdkReplayer");
            String accessKey = optionalStr(options, "accessKey");
            String secretKey = optionalStr(options, "secretKey");
            String endpoint  = optionalStr(options, "endpoint");   // PrivateLink DNS
            if (accessKey != null && secretKey != null || endpoint != null) {
                replayer = (GlueMetadataSink.GlueReplayer) clazz
                        .getConstructor(String.class, String.class, String.class,
                                        String.class, String.class)
                        .newInstance(region, catalogId, accessKey, secretKey, endpoint);
            } else {
                replayer = (GlueMetadataSink.GlueReplayer) clazz
                        .getConstructor(String.class, String.class)
                        .newInstance(region, catalogId);
            }
            log.info("Glue metadata sink '{}' wired with AWS SDK v2 replayer (region={}, catalogId={})",
                     name, region, catalogId);
        } catch (ClassNotFoundException | LinkageError e) {
            // Real replayer is present on the classpath but depends on AWS
            // SDK classes that aren't available. LinkageError covers
            // NoClassDefFoundError, ExceptionInInitializerError, and
            // UnsupportedClassVersionError — all possible outcomes when the
            // AWS SDK jars are missing or incompatible.
            log.warn("Glue metadata sink '{}' requested but AWS SDK v2 (software.amazon.awssdk:glue) " +
                     "is not on the runtime classpath. Using NoOpGlueReplayer — Glue metadata will NOT " +
                     "be replicated. Add the AWS SDK glue/auth/regions jars to enable.", name);
            replayer = new NoOpGlueReplayer();
        } catch (Exception e) {
            // GlueClient construction failed (bad region, bad credentials,
            // VPC endpoint issue). Fail loud — this is a deployment error
            // the operator must see.
            throw new IllegalStateException(
                    "Failed to build Glue replayer for sink '" + name + "': " + e.getMessage(), e);
        }

        return new GlueMetadataSink(name, region, catalogId, sourcePrefix, targetPrefix, replayer);
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    private static String requireStr(Map<String, Object> opts, String... keys) {
        for (String k : keys) {
            Object v = opts.get(k);
            if (v != null) return v.toString();
        }
        throw new IllegalArgumentException(
                "Required option missing: one of " + String.join(", ", keys));
    }

    private static String optionalStr(Map<String, Object> opts, String key) {
        Object v = opts.get(key);
        return v == null ? null : v.toString();
    }

    /** Spec for a single metadata sink from operator config. */
    public static final class SinkSpec {
        public final String              name;
        public final String              kind;
        public final Map<String, Object> options;

        public SinkSpec(String name, String kind, Map<String, Object> options) {
            this.name    = Objects.requireNonNull(name);
            this.kind    = Objects.requireNonNull(kind);
            this.options = Map.copyOf(Objects.requireNonNull(options));
        }
    }

    /** No-op Glue replayer used when the operator hasn't wired AWS SDK. */
    private static final class NoOpGlueReplayer implements GlueMetadataSink.GlueReplayer {
        @Override public void apply(com.xogtatech.artio.dr.common.HmsEvent e, String body) {
            log.debug("[noop glue] event={} body={}...", e.getEventId(),
                      body == null ? null : body.substring(0, Math.min(80, body.length())));
        }
        @Override public void close() {}
    }
}
