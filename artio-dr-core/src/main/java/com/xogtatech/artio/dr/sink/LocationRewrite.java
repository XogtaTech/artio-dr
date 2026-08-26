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

import java.net.URI;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Location rewriting for HMS replication, shared by {@link HmsMetadataSink}
 * (raw JSON body), {@link ThriftHmsReplayer} (deserialized objects), and
 * {@code HmsBootstrapper} (metastore walk). One implementation, one
 * semantics.
 *
 * <h2>Modes</h2>
 *
 * <b>PREFIX</b> (default, original behavior): literal replacement of
 * {@code sourcePrefix} with {@code targetPrefix} —
 * {@code hdfs://cluster-a:8020/warehouse/x} →
 * {@code hdfs://cluster-b:8020/warehouse/x}. Brittle against nameservice
 * variants: {@code hdfs://cluster-a}, {@code hdfs://cluster-a:8020}, and
 * {@code hdfs://nameservice1} may all denote the same cluster in event
 * bodies, and a literal prefix matches only one form.
 *
 * <b>RELATIVE</b>: strip the scheme+authority from HDFS URIs entirely —
 * {@code hdfs://cluster-a/data/x} → {@code /data/x} — so the metastore
 * stores authority-relative locations and every cluster resolves them
 * against its own {@code fs.defaultFS}. This makes the DR metastore
 * portable (failover requires zero location rewriting, and a third
 * cluster restored from the same metadata also just works) and is immune
 * to the nameservice-variant problem by construction. Non-HDFS schemes
 * ({@code s3a://}, {@code abfss://}, {@code gs://}) are never stripped —
 * an object-store location is absolute by nature.
 *
 * <p>An optional authority allow-list confines stripping to known
 * primary-cluster authorities — important on federated estates where a
 * table may legitimately point at a *different* HDFS cluster that DR
 * should not localize. Empty list = strip any HDFS authority.
 *
 * <h2>Caveat (documented, not hidden)</h2>
 * Hive resolves authority-relative locations against {@code fs.defaultFS}
 * at access time; this is standard and widely used for DR portability,
 * but external tools that demand fully-qualified URIs from the metastore
 * will see relative ones. Choose per deployment.
 */
public final class LocationRewrite {

    public enum Mode { PREFIX, RELATIVE }

    /** Matches hdfs://<authority> (authority = up to the next '/' or quote). */
    private static final Pattern HDFS_AUTHORITY =
            Pattern.compile("hdfs://[^/\\\\\"'\\s]+");

    private final Mode         mode;
    private final String       sourcePrefix;      // PREFIX mode
    private final String       targetPrefix;      // PREFIX mode
    private final List<String> stripAuthorities;  // RELATIVE mode; empty = any

    private LocationRewrite(Mode mode, String sourcePrefix, String targetPrefix,
                            List<String> stripAuthorities) {
        this.mode             = mode;
        this.sourcePrefix     = sourcePrefix;
        this.targetPrefix     = targetPrefix;
        this.stripAuthorities = stripAuthorities == null
                ? Collections.emptyList() : List.copyOf(stripAuthorities);
    }

    public static LocationRewrite prefix(String sourcePrefix, String targetPrefix) {
        return new LocationRewrite(Mode.PREFIX,
                Objects.requireNonNull(sourcePrefix),
                Objects.requireNonNull(targetPrefix),
                Collections.emptyList());
    }

    public static LocationRewrite relative(List<String> stripAuthorities) {
        return new LocationRewrite(Mode.RELATIVE, null, null, stripAuthorities);
    }

    public Mode getMode() { return mode; }

    // ── Single-location rewrite (deserialized objects, bootstrapper) ──────

    public String rewriteLocation(String location) {
        if (location == null) return null;
        switch (mode) {
            case PREFIX:
                if (location.startsWith(sourcePrefix)) {
                    return targetPrefix + location.substring(sourcePrefix.length());
                }
                return location;
            case RELATIVE:
            default:
                return relativize(location);
        }
    }

    private String relativize(String location) {
        URI uri;
        try {
            uri = URI.create(location);
        } catch (IllegalArgumentException e) {
            return location;   // not a URI; leave alone
        }
        if (!"hdfs".equalsIgnoreCase(uri.getScheme())) return location;
        String authority = uri.getAuthority() == null ? "" : uri.getAuthority();
        if (!authorityMatches(authority)) return location;
        String path = uri.getPath();
        return (path == null || path.isEmpty()) ? "/" : path;
    }

    private boolean authorityMatches(String authority) {
        if (stripAuthorities.isEmpty()) return true;
        for (String a : stripAuthorities) {
            // Match with and without port: operator lists "cluster-a" and it
            // covers "cluster-a" and "cluster-a:8020".
            if (authority.equalsIgnoreCase(a)) return true;
            int colon = authority.indexOf(':');
            if (colon > 0 && authority.substring(0, colon).equalsIgnoreCase(a)) return true;
        }
        return false;
    }

    // ── Raw JSON body rewrite (HmsMetadataSink, pre-deserialization) ──────

    /**
     * Rewrite every location occurrence in a raw notification body.
     * PREFIX mode: literal replacement (original behavior). RELATIVE mode:
     * remove each matched {@code hdfs://<authority>} token whose authority
     * passes the allow-list, leaving the path that follows it.
     */
    public String rewriteBody(String body) {
        if (body == null) return null;
        switch (mode) {
            case PREFIX:
                return body.replace(sourcePrefix, targetPrefix);
            case RELATIVE:
            default: {
                Matcher m = HDFS_AUTHORITY.matcher(body);
                StringBuilder out = new StringBuilder(body.length());
                while (m.find()) {
                    String token = m.group();                       // hdfs://authority
                    String authority = token.substring("hdfs://".length());
                    m.appendReplacement(out, Matcher.quoteReplacement(
                            authorityMatches(authority) ? "" : token));
                }
                m.appendTail(out);
                return out.toString();
            }
        }
    }

    @Override
    public String toString() {
        return mode == Mode.PREFIX
                ? "LocationRewrite{PREFIX " + sourcePrefix + " -> " + targetPrefix + "}"
                : "LocationRewrite{RELATIVE strip=" +
                  (stripAuthorities.isEmpty() ? "<any hdfs authority>" : stripAuthorities) + "}";
    }
}
