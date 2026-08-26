/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.common;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Glob-based path filter applied at the preparation stage of every event
 * pipeline (live Inotify, live HMS notification, FSImage seed, edit-log
 * replay, DistCp source selection). A single operator-configured filter
 * determines, for every path-bearing event, whether it enters the
 * replication pipeline at all.
 *
 * <h2>Why at the preparation stage</h2>
 *
 * Filtering here has three payoffs:
 * <ol>
 *     <li>Excluded events never consume {@code DelayBuffer} memory or
 *         {@code EventCorrelator} correlation slots.</li>
 *     <li>Excluded events never enter the dispatcher, audit writer, or
 *         metrics counters — no cost downstream.</li>
 *     <li>A single configuration point is the whole story — there is no
 *         "filter for live but not catch-up" foot-gun.</li>
 * </ol>
 *
 * <h2>Architectural implication</h2>
 *
 * This reverses the earlier "DR is an exact mirror — every event
 * replicates" principle. DR is now "a filtered mirror, filter-consistent
 * across all ingestion paths." Consistency matters: an HDFS event on a
 * path that the live Inotify source filters must also be filtered by
 * the edit-log replay (same path, same filter) — otherwise catch-up
 * after a daemon outage would replicate events that live would have
 * skipped, producing divergent DR state.
 *
 * <h2>Glob syntax</h2>
 *
 * <ul>
 *     <li>{@code *} — any sequence of characters, not crossing '/'</li>
 *     <li>{@code **} — any sequence of characters, including '/'</li>
 *     <li>{@code ?} — a single character, not '/'</li>
 *     <li>Everything else is a literal</li>
 * </ul>
 *
 * Common patterns:
 * <pre>
 *   /warehouse/&#42;&#42;                     — everything under /warehouse
 *   /warehouse/&#42;&#42;/_temporary/&#42;&#42; — any _temporary dir at any depth
 *   /warehouse/&#42;.db/staging_&#42;        — staging tables in any Hive DB
 *   /user/&#42;/trash/&#42;&#42;              — per-user trash folders
 * </pre>
 *
 * <h2>Matching semantics</h2>
 *
 * <pre>
 *   shouldReplicate(path):
 *     if no include patterns configured:
 *         candidate = true                     // default include-all
 *     else:
 *         candidate = any include pattern matches path
 *     if any exclude pattern matches path:
 *         return false                         // excludes override
 *     return candidate
 * </pre>
 *
 * A path that doesn't match any include pattern is rejected.
 * A path that matches both an include and an exclude is rejected.
 * A {@code null} path is always rejected.
 *
 * <h2>Thread safety</h2>
 *
 * Immutable after construction. Safe to share across threads, Spark
 * partitions, and event-source pollers.
 */
public final class PathFilter {

    /** A filter that passes every non-null path. Used when no config is present. */
    public static final PathFilter ALLOW_ALL = new PathFilter(
            Collections.emptyList(), Collections.emptyList(),
            Collections.emptyList(), Collections.emptyList());

    private final List<String>  rawIncludes;
    private final List<String>  rawExcludes;
    private final List<Pattern> includes;
    private final List<Pattern> excludes;

    private PathFilter(List<String> rawIncludes, List<String> rawExcludes,
                       List<Pattern> includes, List<Pattern> excludes) {
        this.rawIncludes = rawIncludes;
        this.rawExcludes = rawExcludes;
        this.includes    = includes;
        this.excludes    = excludes;
    }

    /**
     * Build a {@code PathFilter} from raw glob strings. Accepts null or
     * empty lists for either parameter. Empty includes means "include all
     * by default"; empty excludes means "no exclusions."
     */
    public static PathFilter of(List<String> includeGlobs, List<String> excludeGlobs) {
        List<String> ri = includeGlobs == null ? Collections.emptyList() : List.copyOf(includeGlobs);
        List<String> re = excludeGlobs == null ? Collections.emptyList() : List.copyOf(excludeGlobs);
        if (ri.isEmpty() && re.isEmpty()) return ALLOW_ALL;

        List<Pattern> inc = new ArrayList<>(ri.size());
        for (String g : ri) inc.add(compile(g));
        List<Pattern> exc = new ArrayList<>(re.size());
        for (String g : re) exc.add(compile(g));
        return new PathFilter(ri, re, Collections.unmodifiableList(inc),
                              Collections.unmodifiableList(exc));
    }

    /** Whether a given path should flow into the replication pipeline. */
    public boolean shouldReplicate(String path) {
        if (path == null) return false;

        boolean included = includes.isEmpty();   // empty includes = include-all default
        if (!included) {
            for (Pattern p : includes) {
                if (p.matcher(path).matches()) { included = true; break; }
            }
        }
        if (!included) return false;

        for (Pattern p : excludes) {
            if (p.matcher(path).matches()) return false;
        }
        return true;
    }

    public List<String> getIncludeGlobs() { return rawIncludes; }
    public List<String> getExcludeGlobs() { return rawExcludes; }
    public boolean isAllowAll() { return this == ALLOW_ALL
            || (includes.isEmpty() && excludes.isEmpty()); }

    /**
     * Exclude globs translated to Java regex strings. Used by tools that
     * consume regex (e.g. DistCp's {@code -filters}) so they apply the
     * identical exclusion semantics as this filter.
     */
    public List<String> getExcludeRegexes() {
        if (excludes.isEmpty()) return Collections.emptyList();
        List<String> out = new ArrayList<>(excludes.size());
        for (Pattern p : excludes) out.add(p.pattern());
        return Collections.unmodifiableList(out);
    }

    @Override
    public String toString() {
        return "PathFilter{include=" + rawIncludes + ", exclude=" + rawExcludes + "}";
    }

    // ── Glob → regex translation ───────────────────────────────────────────

    /**
     * Compile a glob to a {@link Pattern}. Handles the four operators above
     * (*, **, ?, literal) and quotes everything else. Produced regexes
     * anchor with {@code ^...$} via the caller using {@code Pattern.matches()}.
     */
    static Pattern compile(String glob) {
        Objects.requireNonNull(glob, "glob");
        StringBuilder re = new StringBuilder(glob.length() * 2);
        int i = 0, n = glob.length();
        while (i < n) {
            char c = glob.charAt(i);
            switch (c) {
                case '*':
                    if (i + 1 < n && glob.charAt(i + 1) == '*') {
                        re.append(".*");          // ** — matches anything including '/'
                        i += 2;
                    } else {
                        re.append("[^/]*");       // *  — matches anything except '/'
                        i++;
                    }
                    break;
                case '?':
                    re.append("[^/]");
                    i++;
                    break;
                // Regex metachars that need quoting
                case '.': case '(': case ')': case '+': case '|':
                case '^': case '$': case '@': case '%':
                case '{': case '}': case '[': case ']':
                case '\\':
                    re.append("\\").append(c);
                    i++;
                    break;
                default:
                    re.append(c);
                    i++;
            }
        }
        return Pattern.compile(re.toString());
    }
}
