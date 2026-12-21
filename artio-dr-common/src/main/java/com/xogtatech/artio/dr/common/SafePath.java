// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * A path as a list of segments, refusing every spelling that could step
 * outside the place it is meant to name. The JVM twin of the Go daemon's
 * {@code internal/safepath}; both refuse the same inputs.
 *
 * <p>A path reaches the engine from the primary — an inotify event, an
 * edit-log record, a metastore location — and becomes a path on the DR side
 * by being appended to a configured root. Lexical cleaning
 * ({@code URI.normalize}, Hadoop's {@code Path}) is the wrong tool for that:
 * it resolves {@code /warehouse/../../etc/passwd} to {@code /etc/passwd}
 * instead of refusing it. So nothing here cleans. A path is split on
 * {@code /}, and any segment that is empty, {@code .}, {@code ..}, carries a
 * separator, backslash or control character, or decodes (once, percent) to
 * one of those, is refused; a segment still percent-encoded after one decode
 * is refused as double-encoded.
 */
public final class SafePath {

    private SafePath() {}

    /** The refusal: the path as given and what is wrong with it. */
    public static final class UnsafePathException extends IllegalArgumentException {
        private static final long serialVersionUID = 1L;
        private final String path;
        private final String reason;

        public UnsafePathException(String path, String reason) {
            super("unsafe path \"" + path + "\": " + reason);
            this.path = path;
            this.reason = reason;
        }

        public String path()   { return path; }
        public String reason() { return reason; }

        /** The same refusal, reported against the path as it was given. */
        public UnsafePathException relabel(String given) {
            return new UnsafePathException(given, reason);
        }
    }

    /**
     * Splits an absolute slash path into checked segments. {@code "/"} is no
     * segments. With {@code allowTrailingSlash}, one trailing {@code /} is
     * accepted (metastore locations sometimes carry one).
     */
    public static List<String> segments(String p, boolean allowTrailingSlash) {
        if (p == null || p.isEmpty()) throw new UnsafePathException(String.valueOf(p), "empty path");
        if (!p.startsWith("/")) throw new UnsafePathException(p, "not an absolute path");
        if (p.equals("/")) return List.of();
        String body = p.substring(1);
        if (allowTrailingSlash && body.endsWith("/")) body = body.substring(0, body.length() - 1);
        List<String> out = new ArrayList<>();
        for (String part : body.split("/", -1)) {
            try {
                checkSegment(part);
            } catch (UnsafePathException e) {
                throw e.relabel(p);
            }
            out.add(part);
        }
        return List.copyOf(out);
    }

    /** Refuses one segment (see the class comment). */
    public static void checkSegment(String segment) {
        String problem = problem(segment);
        if (problem != null) throw new UnsafePathException(segment, problem);
        String decoded = decodeOnce(segment);
        if (decoded == null) return;
        problem = problem(decoded);
        if (problem != null) throw new UnsafePathException(segment, "percent-encoded " + problem);
        if (decodeOnce(decoded) != null) throw new UnsafePathException(segment, "double percent-encoding");
    }

    private static String problem(String segment) {
        if (segment.isEmpty()) return "empty segment";
        if (segment.equals(".") || segment.equals("..")) return "dot segment " + segment;
        for (int i = 0; i < segment.length(); i++) {
            char c = segment.charAt(i);
            if (c == '/') return "separator inside a segment";
            // Azure Blob turns "\" into "/" and Windows tools treat it as a
            // separator; HDFS never needs one in a replicated path.
            if (c == '\\') return "backslash in a segment";
            if (c < 0x20 || c == 0x7f) return "control character in a segment";
        }
        return null;
    }

    /** Decodes every well-formed %XX once; null when there was none. */
    private static String decodeOnce(String s) {
        if (s.indexOf('%') < 0) return null;
        byte[] raw = s.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream(raw.length);
        boolean changed = false;
        for (int i = 0; i < raw.length; i++) {
            if (raw[i] == '%' && i + 2 < raw.length && hex(raw[i + 1]) >= 0 && hex(raw[i + 2]) >= 0) {
                out.write(hex(raw[i + 1]) << 4 | hex(raw[i + 2]));
                i += 2;
                changed = true;
            } else {
                out.write(raw[i]);
            }
        }
        return changed ? out.toString(StandardCharsets.UTF_8) : null;
    }

    private static int hex(byte c) {
        if (c >= '0' && c <= '9') return c - '0';
        if (c >= 'a' && c <= 'f') return c - 'a' + 10;
        if (c >= 'A' && c <= 'F') return c - 'A' + 10;
        return -1;
    }

    /** Segments under an already-checked root, one {@code /} apart, uncleaned. */
    public static String join(String root, List<String> segments) {
        String r = root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
        if (segments.isEmpty()) return r.isEmpty() ? "/" : r;
        return r + "/" + String.join("/", segments);
    }

    /**
     * {@code scheme://authority/path} split into {scheme, authority, path};
     * null for anything without {@code ://} before the first {@code /}. The
     * path of {@code scheme://authority} alone is {@code "/"}.
     */
    public static String[] splitQualified(String p) {
        int idx = p.indexOf("://");
        if (idx <= 0) return null;
        String scheme = p.substring(0, idx);
        if (scheme.indexOf('/') >= 0 || scheme.indexOf('\\') >= 0) return null;
        String after = p.substring(idx + 3);
        int slash = after.indexOf('/');
        if (slash < 0) return new String[] {scheme, after, "/"};
        return new String[] {scheme, after.substring(0, slash), after.substring(slash)};
    }

    /**
     * The path of a configured prefix in any form Hadoop writes one:
     * {@code scheme://authority/path}, {@code scheme:/path}
     * ({@code file:/tmp/x}) or a bare {@code /path}; null for anything else.
     */
    public static String pathPart(String prefix) {
        String[] q = splitQualified(prefix);
        if (q != null) return q[2];
        if (prefix.startsWith("/")) return prefix;
        int colon = prefix.indexOf(':');
        if (colon > 0 && prefix.substring(0, colon).matches("[A-Za-z][A-Za-z0-9+.-]*")
                && prefix.startsWith("/", colon + 1)) {
            return prefix.substring(colon + 1);
        }
        return null;
    }

    /** Case-insensitive comparison for an authority (host names are). */
    public static boolean sameAuthority(String a, String b) {
        return a.toLowerCase(Locale.ROOT).equals(b.toLowerCase(Locale.ROOT));
    }
}
