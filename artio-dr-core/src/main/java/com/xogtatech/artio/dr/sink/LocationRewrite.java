// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.SafePath;
import com.xogtatech.artio.dr.common.SafePath.UnsafePathException;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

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
 * <p>The authority list is required and confines stripping to the
 * primary's own authorities, each compared as a whole string
 * (case-insensitively, as host names are): {@code cluster-a} does not cover
 * {@code cluster-a:8020}, and {@code user@cluster-a:8020} is neither. An
 * empty list is refused — it would strip a federated cluster's authority and
 * make its location look local.
 *
 * <h2>Safety</h2>
 * A location is rewritten only when the match ends at a segment boundary:
 * with a source of {@code hdfs://nn:8020/warehouse},
 * {@code hdfs://nn:8020/warehouse-evil/t} is a different directory and is
 * left alone. The path after the match is checked segment by segment
 * ({@link SafePath}) and never cleaned: a {@code ..}, {@code .}, empty
 * segment, percent-encoded traversal, double encoding or a JSON escape in it
 * makes the rewrite throw {@link UnsafePathException}.
 *
 * <h2>Caveat (documented, not hidden)</h2>
 * Hive resolves authority-relative locations against {@code fs.defaultFS}
 * at access time; this is standard and widely used for DR portability,
 * but external tools that demand fully-qualified URIs from the metastore
 * will see relative ones. Choose per deployment.
 */
public final class LocationRewrite {

    public enum Mode { PREFIX, RELATIVE }

    private static final String HDFS = "hdfs://";

    private final Mode         mode;
    private final String       sourcePrefix;      // PREFIX mode, no trailing '/'
    private final String       targetPrefix;      // PREFIX mode, no trailing '/'
    private final List<String> stripAuthorities;  // RELATIVE mode; never empty

    private LocationRewrite(Mode mode, String sourcePrefix, String targetPrefix,
                            List<String> stripAuthorities) {
        this.mode             = mode;
        this.sourcePrefix     = sourcePrefix;
        this.targetPrefix     = targetPrefix;
        this.stripAuthorities = stripAuthorities;
    }

    public static LocationRewrite prefix(String sourcePrefix, String targetPrefix) {
        Objects.requireNonNull(sourcePrefix);
        Objects.requireNonNull(targetPrefix);
        checkPrefix(sourcePrefix);
        checkPrefix(targetPrefix);
        return new LocationRewrite(Mode.PREFIX, trim(sourcePrefix), trim(targetPrefix),
                Collections.emptyList());
    }

    public static LocationRewrite relative(List<String> stripAuthorities) {
        List<String> strip = new ArrayList<>();
        if (stripAuthorities != null) {
            for (String a : stripAuthorities) {
                if (a != null && !a.trim().isEmpty()) strip.add(a.trim());
            }
        }
        if (strip.isEmpty()) {
            throw new IllegalArgumentException("RELATIVE location rewriting requires stripAuthorities: "
                    + "the primary's authorities, each exactly as locations spell it (host:port and "
                    + "nameservice); an empty list would strip any cluster's authority");
        }
        return new LocationRewrite(Mode.RELATIVE, null, null, List.copyOf(strip));
    }

    public Mode getMode() { return mode; }

    /** Drops a trailing '/' so every prefix ends where a segment does. */
    private static String trim(String prefix) {
        String t = prefix;
        while (t.endsWith("/") && !t.endsWith("://")) t = t.substring(0, t.length() - 1);
        return t.isEmpty() ? prefix : t;
    }

    /** A configured prefix is Artio's own setting: refused when unclean. */
    private static void checkPrefix(String prefix) {
        String rest = SafePath.pathPart(prefix);
        if (rest == null) {
            throw new IllegalArgumentException("location prefix \"" + prefix
                    + "\" is not scheme://authority[/path], scheme:/path or an absolute path");
        }
        try {
            SafePath.segments(rest, true);
        } catch (UnsafePathException e) {
            throw e.relabel(prefix);
        }
    }

    // ── Single-location rewrite (deserialized objects, bootstrapper) ──────

    /**
     * Rewrites one location. A location this rewrite does not own is
     * returned unchanged; one it owns whose path is unsafe throws
     * {@link UnsafePathException}.
     */
    public String rewriteLocation(String location) {
        if (location == null) return null;
        if (mode == Mode.PREFIX) {
            if (location.equals(sourcePrefix)) return targetPrefix;
            if (location.startsWith(sourcePrefix + "/")) {
                String rest = location.substring(sourcePrefix.length());
                checkLocationPath(rest, location);
                return targetPrefix + rest;
            }
            return location;
        }
        String[] q = SafePath.splitQualified(location);
        if (q == null || !"hdfs".equalsIgnoreCase(q[0]) || !authorityListed(q[1])) return location;
        checkLocationPath(q[2], location);
        return q[2];
    }

    private boolean authorityListed(String authority) {
        for (String a : stripAuthorities) {
            if (SafePath.sameAuthority(a, authority)) return true;
        }
        return false;
    }

    // ── Raw JSON body rewrite (HmsMetadataSink, pre-deserialization) ──────

    /**
     * Rewrites every owned location in a raw notification body the way
     * {@link #rewriteLocation} rewrites one. Any owned location with an
     * unsafe path throws: a partial rewrite would replay the rest.
     */
    public String rewriteBody(String body) {
        if (body == null) return null;
        StringBuilder out = new StringBuilder(body.length());
        int i = 0;
        while (i < body.length()) {
            if (i > 0 && !startsLocation(body.charAt(i - 1))) {
                out.append(body.charAt(i++));
                continue;
            }
            int[] consumed = new int[1];
            String replacement = matchAt(body, i, consumed);
            if (replacement == null) {
                out.append(body.charAt(i++));
                continue;
            }
            out.append(replacement);
            i += consumed[0];
        }
        return out.toString();
    }

    private String matchAt(String body, int i, int[] consumed) {
        if (mode == Mode.PREFIX) {
            if (!body.startsWith(sourcePrefix, i)) return null;
            int start = i + sourcePrefix.length();
            int end = locationEnd(body, start);
            String rest = body.substring(start, end);
            if (!rest.isEmpty() && rest.charAt(0) != '/') return null;   // not a segment boundary
            checkLocationPath(rest, body.substring(i, end));
            consumed[0] = end - i;
            return targetPrefix + rest;
        }
        if (!body.regionMatches(true, i, HDFS, 0, HDFS.length())) return null;
        int authorityStart = i + HDFS.length();
        int authorityEnd = authorityStart;
        while (authorityEnd < body.length() && !authorityEnds(body.charAt(authorityEnd))) authorityEnd++;
        if (!authorityListed(body.substring(authorityStart, authorityEnd))) return null;
        int end = locationEnd(body, authorityEnd);
        String rest = body.substring(authorityEnd, end);
        if (rest.isEmpty()) {
            consumed[0] = end - i;
            return "/";
        }
        if (rest.charAt(0) != '/') return null;
        checkLocationPath(rest, body.substring(i, end));
        consumed[0] = end - i;
        return rest;
    }

    /**
     * Where a location continuing at {@code start} ends: the closing quote of
     * its JSON string — a bare {@code "}, or the escaped {@code \"} of a
     * document nested in a string — or the end of the body. Any other escape
     * (an escaped slash, a unicode escape, an escaped backslash) would be decoded into the
     * path by the replayer after it was checked here, so it is refused.
     */
    private static int locationEnd(String body, int start) {
        for (int j = start; j < body.length(); j++) {
            char c = body.charAt(j);
            if (c == '"') return j;
            if (c == '\\') {
                int k = j;
                while (k < body.length() && body.charAt(k) == '\\') k++;
                if (k < body.length() && body.charAt(k) == '"') return j;
                throw new UnsafePathException(body.substring(start, Math.min(body.length(), k + 1)),
                        "escaped character in a location");
            }
            if (c < 0x20 || c == 0x7f) return j;
        }
        return body.length();
    }

    private static void checkLocationPath(String rest, String location) {
        if (rest.isEmpty()) return;
        try {
            SafePath.segments(rest, true);
        } catch (UnsafePathException e) {
            throw e.relabel(location);
        }
    }

    /** A location starts a JSON string or follows a separator, never mid-token. */
    private static boolean startsLocation(char c) {
        switch (c) {
            case '"': case '\'': case ' ': case '\t': case '\n': case '\r':
            case '=': case ',': case '(': case '[': case '{': case ':':
                return true;
            default:
                return false;
        }
    }

    private static boolean authorityEnds(char c) {
        return c == '/' || c == '"' || c == '\\' || c == '\'' || c <= ' ' || c == 0x7f;
    }

    @Override
    public String toString() {
        return mode == Mode.PREFIX
                ? "LocationRewrite{PREFIX " + sourcePrefix + " -> " + targetPrefix + "}"
                : "LocationRewrite{RELATIVE strip=" + stripAuthorities + "}";
    }
}
