// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.catchup;

import com.xogtatech.artio.dr.common.Watermarks;
import com.xogtatech.artio.dr.state.StateStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

/**
 * Last-resort rescue strategy. Used when the edit log has been purged from
 * every source Artio DR can reach.
 *
 * <p><b>Invariant:</b> we only reach this strategy when catch-up has no other
 * option. If the edit log is still available anywhere, {@link EditLogReplayStrategy}
 * handles it more precisely and more cheaply. DistCp is:
 * <ul>
 *     <li>Expensive — walks the whole namespace, even parts that haven't changed
 *     <li>Imprecise — can't see deletions that happened during the outage
 *         (the DR target has files the primary doesn't anymore; {@code -delete}
 *         option works but is operationally risky)
 *     <li>Externally dependent — shells out to the {@code hadoop} CLI, which is
 *         an operational surface we don't fully own
 * </ul>
 *
 * <p>Acceptable for this role because it IS a rescue — rare, and we want the
 * boring well-tested tool rather than a clever new one.
 *
 * <p><b>Mechanism:</b>
 * <ol>
 *     <li>Capture the current primary txId as our target (via DFSClient RPC)
 *     <li>Shell out to {@code hadoop distcp -update -m <mappers> -bandwidth <mb>}
 *         with source = primary path, dest = DR path
 *     <li>Stream the subprocess output to the daemon log so operators can see
 *         progress (DistCp writes YARN app URL to stderr — we surface it)
 *     <li>Wait for the process to exit; non-zero exit is a failure
 *     <li>On success, set watermark to the captured target txId; live
 *         replication resumes from there
 * </ol>
 *
 * <p>This strategy does NOT emit events through the {@link CatchupEventEmitter}
 * channel — DistCp moves bytes itself. The emitter parameter is accepted (and
 * ignored) for interface uniformity.
 */
public final class DistCpRescueStrategy implements CatchupStrategy {

    private static final Logger log = LoggerFactory.getLogger(DistCpRescueStrategy.class);

    private final URI               primaryNameNodeUri;
    private final URI               drNameNodeUri;
    private final CatchupConfig     config;
    private final StateStore        stateStore;
    private final List<String>      sourcePaths;
    private final EditLogByteSource editLogByteSource;   // for post-DistCp watermark anchoring
    private final com.xogtatech.artio.dr.common.PathFilter pathFilter;

    public DistCpRescueStrategy(URI primaryNameNodeUri,
                                 URI drNameNodeUri,
                                 CatchupConfig config,
                                 StateStore stateStore,
                                 List<String> sourcePaths,
                                 EditLogByteSource editLogByteSource) {
        this(primaryNameNodeUri, drNameNodeUri, config, stateStore, sourcePaths,
             editLogByteSource, com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL);
    }

    public DistCpRescueStrategy(URI primaryNameNodeUri,
                                 URI drNameNodeUri,
                                 CatchupConfig config,
                                 StateStore stateStore,
                                 List<String> sourcePaths,
                                 EditLogByteSource editLogByteSource,
                                 com.xogtatech.artio.dr.common.PathFilter pathFilter) {
        this.primaryNameNodeUri = Objects.requireNonNull(primaryNameNodeUri);
        this.drNameNodeUri      = Objects.requireNonNull(drNameNodeUri);
        this.config             = Objects.requireNonNull(config);
        this.stateStore         = Objects.requireNonNull(stateStore);
        this.sourcePaths        = List.copyOf(Objects.requireNonNull(sourcePaths));
        this.editLogByteSource  = Objects.requireNonNull(editLogByteSource,
                "DistCpRescueStrategy needs an edit log byte source to anchor the post-rescue watermark");
        this.pathFilter         = pathFilter == null
                                    ? com.xogtatech.artio.dr.common.PathFilter.ALLOW_ALL
                                    : pathFilter;
    }

    @Override
    public String name() { return "DistCpRescueStrategy"; }

    @Override
    public Result execute(Watermarks start, CatchupEventEmitter emitter) throws Exception {
        if (!config.distcpEnabled) {
            throw new IllegalStateException(
                    "DistCp rescue triggered but catchup.distcp.enabled=false. " +
                    "The edit log has aged out of all configured sources, and DistCp " +
                    "is the only remaining option. Enable catchup.distcp.enabled in " +
                    "the daemon config, OR restore the DR target from a known-good " +
                    "snapshot and clear the watermark to force a fresh seed.");
        }
        if (sourcePaths.isEmpty()) {
            throw new IllegalStateException(
                    "DistCp rescue requires at least one source path. Set " +
                    "catchup.fsimage.includePaths or operator-specific source paths.");
        }

        log.warn("DistCp rescue starting. This will walk the primary namespace and " +
                 "copy delta to DR. Expect runtime proportional to namespace size.");

        // Materialize the exclude globs as a DistCp -filters file. DistCp's
        // -filters flag takes a newline-delimited list of Java regex patterns;
        // any path matching any regex is skipped by the copy.
        //
        // We translate our glob patterns (* ** ?) to regex using the same
        // compile() helper PathFilter itself uses, so the exclusion semantics
        // are bit-identical between live filtering and rescue filtering.
        //
        // LIMITATION: includeGlobs are NOT propagated to DistCp. DistCp's
        // source-path selection is prefix-based, not glob-based, so we rely
        // on the operator's `sourcePaths` config being tight enough. If
        // includeGlobs are tighter than sourcePaths, some data gets DistCp'd
        // that live replication would filter out — the post-rescue DR holds
        // those as orphans. Live replication never adds to them (filter
        // excludes future events); operator can clean up on DR side if needed.
        java.io.File filtersFile = writeDistCpFiltersFile();
        try {
            for (String sourcePath : sourcePaths) {
                runDistCp(sourcePath, filtersFile);
            }
        } finally {
            if (filtersFile != null) {
                //noinspection ResultOfMethodCallIgnored
                filtersFile.delete();
            }
        }

        // Anchor the watermark at the current minimum txId available in the edit log.
        // Rationale: during the hours-to-days DistCp runtime, the primary generated
        // many new transactions. Those are now in the edit log (JN/Standby NN) and
        // are within retention. We hand off to EditLogReplayStrategy which will
        // pick up from `minAvailableTxId - 1` and replay forward, covering both
        // the DistCp runtime delta AND any additional time elapsed.
        //
        // If the edit log source happens to have nothing available post-DistCp
        // (cluster is totally idle, no new txs), we settle the watermark at -1
        // and let live replication take over — it will advance the watermark
        // naturally on the first real event.
        List<EditLogByteSource.Segment> postRescueSegments =
                editLogByteSource.manifest(0L);   // "give me everything you have"
        long anchorTxId;
        if (postRescueSegments.isEmpty()) {
            anchorTxId = start.getLastHdfsTxId();   // preserve original; live will advance
            log.warn("Post-DistCp: edit log source has no segments. Keeping watermark at {} " +
                     "and expecting live replication to advance it on the next primary write.",
                     anchorTxId);
        } else {
            // Chain into edit-log replay starting from the earliest available segment.
            // That segment boundary is guaranteed to be lower than the primary's
            // current highest txId, so replay has a real forward range to process.
            anchorTxId = postRescueSegments.get(0).firstTxId - 1;
            log.info("Post-DistCp: chaining into edit-log replay from txId={} " +
                     "({} segments available)", anchorTxId, postRescueSegments.size());
        }

        stateStore.writeWatermarks(
                new Watermarks(anchorTxId, start.getLastHmsEventId(), Instant.now()));

        log.info("DistCp rescue body complete. Watermark set to txId={}. " +
                 "Coordinator will now run edit-log replay if segments are available, " +
                 "otherwise live replication takes over.", anchorTxId);
        return Result.needsEditLogReplay(anchorTxId);
    }

    // ── Subprocess management ──────────────────────────────────────────────

    private void runDistCp(String sourcePath, java.io.File filtersFile) throws Exception {
        String srcUrl  = primaryNameNodeUri.toString() + sourcePath;
        String destUrl = drNameNodeUri.toString()      + sourcePath;

        List<String> cmd = new ArrayList<>();
        cmd.add("hadoop");
        cmd.add("distcp");
        cmd.add("-update");
        cmd.add("-m");           cmd.add(String.valueOf(config.distcpMappers));
        cmd.add("-bandwidth");   cmd.add(String.valueOf(config.distcpBandwidthMb));
        if (filtersFile != null) {
            cmd.add("-filters");
            cmd.add(filtersFile.getAbsolutePath());
        }
        // -direct: write straight to target (no temp rename). Safer for large copies
        // and avoids the well-known object-storage rename performance cliff — but
        // mildly less atomic. Worth it here because for HDFS→HDFS DR the "atomic
        // rename" guarantee is redundant (we're already past the point where it
        // would help — if rescue fails mid-flight, live replication + the next
        // rescue attempt fill any gaps).
        cmd.add("-direct");
        cmd.addAll(config.distcpExtraArgs);
        cmd.add(srcUrl);
        cmd.add(destUrl);

        log.info("Running: {}", String.join(" ", cmd));

        ProcessBuilder pb = new ProcessBuilder(cmd).redirectErrorStream(true); // nosemgrep: java.lang.security.audit.command-injection-process-builder.command-injection-process-builder -- an argv list with no shell; source and destination are hdfs:// URLs built by the daemon, the rest operator config
        Process proc = pb.start();

        // Stream output to the daemon log so operators see progress + YARN URL
        Thread streamer = new Thread(() -> {
            try (BufferedReader r = new BufferedReader(new InputStreamReader(
                    proc.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = r.readLine()) != null) {
                    log.info("  [distcp] {}", line);
                }
            } catch (Exception e) {
                log.warn("Failed to stream distcp output", e);
            }
        }, "artio-dr-distcp-output");
        streamer.setDaemon(true);
        streamer.start();

        // DistCp of a large namespace can run for hours. No timeout here — the
        // daemon can be killed if the operator wants to abort; we'll pick up
        // on restart.
        int exit = proc.waitFor();
        streamer.join(TimeUnit.SECONDS.toMillis(5));

        if (exit != 0) {
            throw new IllegalStateException(
                    "DistCp subprocess exited with code " + exit +
                    " for source path " + sourcePath +
                    ". Check the daemon log above for DistCp output, including " +
                    "the YARN application URL. Rescue will be retried on daemon restart.");
        }

        log.info("DistCp succeeded for source path {}", sourcePath);
    }

    /**
     * Materialize the active {@link com.xogtatech.artio.dr.common.PathFilter}'s
     * exclude globs to a temp file in the format DistCp's {@code -filters}
     * flag expects (one Java regex per line). Returns null if the filter has
     * no excludes — the caller skips the {@code -filters} argument entirely.
     *
     * <p>The regex produced here is identical to what
     * {@link com.xogtatech.artio.dr.common.PathFilter} compiles internally,
     * so live filtering and rescue filtering agree on exclusion.
     */
    private java.io.File writeDistCpFiltersFile() throws java.io.IOException {
        java.util.List<String> excludeRegexes = pathFilter.getExcludeRegexes();
        if (excludeRegexes == null || excludeRegexes.isEmpty()) {
            log.info("DistCp rescue: no exclude globs configured; running without -filters.");
            return null;
        }

        java.io.File tmp = java.io.File.createTempFile("artio-dr-distcp-filters-", ".txt");
        try (java.io.PrintWriter w = new java.io.PrintWriter(
                new java.io.BufferedWriter(new java.io.FileWriter(tmp)))) {
            for (String regex : excludeRegexes) {
                w.println(regex);
            }
        }
        log.info("DistCp rescue: wrote {} exclude regex(es) to {}",
                 excludeRegexes.size(), tmp);
        return tmp;
    }
}
