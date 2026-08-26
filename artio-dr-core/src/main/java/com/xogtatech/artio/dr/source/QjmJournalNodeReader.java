/*
 * Copyright 2026 xogtatech.com
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 */
package com.xogtatech.artio.dr.source;

import org.apache.hadoop.conf.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.URI;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * QJM-based {@link JournalNodeReader} skeleton.
 *
 * <p><b>Implementation strategy</b>: this class establishes the interface and
 * lifecycle. The wire-level interaction with JournalNodes is architected as a
 * background poller thread that:
 *
 * <ol>
 *     <li>Connects to the JournalNodes using {@code QuorumJournalManager} from
 *         {@code hadoop-hdfs} (server jar, not client — this is a deliberate
 *         dependency we accept because QJM is a stable server-side API).
 *     <li>Calls {@code selectInputStreams(fromTxId, ...)} to get an
 *         {@code EditLogInputStream}.
 *     <li>Reads {@code FSEditLogOp} instances from the stream, projects them
 *         to {@link EditRecord} using reflection or the public getter contract
 *         on {@code FSEditLogOp} subclasses.
 *     <li>Enqueues records onto a bounded {@link BlockingQueue} that
 *         {@link #nextRecord(long)} drains.
 *     <li>On segment exhaustion, calls {@code selectInputStreams} again at the
 *         new position to transition to the next finalized segment or the
 *         in-progress segment.
 * </ol>
 *
 * <p><b>Drop 2 scope</b>: this class provides the lifecycle, queue, and wire
 * contract. The actual QJM integration requires taking {@code hadoop-hdfs}
 * as a build dependency (not just {@code hadoop-hdfs-client}), which is a
 * larger conversation — it affects the daemon shaded JAR size and licensing
 * (still all Apache 2.0, but pulls in ~50MB of server classes). The wiring
 * to {@code QuorumJournalManager} is marked {@code TODO Drop 2b} and throws
 * {@link UnsupportedOperationException} if constructed today. Unit tests use
 * the {@code MemoryJournalNodeReader} in tests package for daemon-level
 * verification.
 *
 * <p><b>Why not take the dependency now</b>: keeping Drop 2 reviewable. The
 * abstraction is what matters for the design; the QJM wiring is mechanical
 * work against a known-stable API and does not affect any other component.
 */
public final class QjmJournalNodeReader implements JournalNodeReader {

    private static final Logger log = LoggerFactory.getLogger(QjmJournalNodeReader.class);

    private final List<URI>      journalNodes;
    private final String         nameServiceId;
    private final Configuration  conf;
    private final BlockingQueue<EditRecord> queue;
    private volatile Thread      pollerThread;
    private volatile boolean     closed = false;

    public QjmJournalNodeReader(List<URI> journalNodes, String nameServiceId, Configuration conf) {
        this.journalNodes  = List.copyOf(Objects.requireNonNull(journalNodes));
        this.nameServiceId = Objects.requireNonNull(nameServiceId);
        this.conf          = Objects.requireNonNull(conf);
        this.queue         = new ArrayBlockingQueue<>(10_000);
    }

    @Override
    public void open(long startTxId) throws IOException {
        // TODO Drop 2b: construct QuorumJournalManager and start poller thread.
        //
        // Sketch of the real implementation:
        //
        //   NamespaceInfo nsInfo = /* obtain from active NN via RPC */;
        //   URI qjmUri = URI.create("qjournal://" + joinedJns + "/" + nameServiceId);
        //   QuorumJournalManager qjm = new QuorumJournalManager(conf, qjmUri, nsInfo);
        //
        //   pollerThread = new Thread(() -> {
        //       long cursor = startTxId;
        //       while (!closed) {
        //           Collection<EditLogInputStream> streams = new ArrayList<>();
        //           qjm.selectInputStreams(streams, cursor, true, false);
        //           for (EditLogInputStream s : streams) {
        //               FSEditLogOp op;
        //               while ((op = s.readOp()) != null && !closed) {
        //                   queue.put(project(op));
        //                   cursor = op.getTransactionId() + 1;
        //               }
        //               s.close();
        //           }
        //           Thread.sleep(50);  // micro-gap between segment fetches
        //       }
        //   }, "artio-dr-editlog-poller");
        //   pollerThread.setDaemon(true);
        //   pollerThread.start();

        throw new UnsupportedOperationException(
                "QJM wiring deferred to Drop 2b — use MemoryJournalNodeReader (tests) "
              + "or InotifyEventSource (production fallback) in Drop 2.");
    }

    @Override
    public EditRecord nextRecord(long timeoutMs) throws InterruptedException {
        return queue.poll(timeoutMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void reconnect() throws IOException {
        // TODO Drop 2b: fail over to alternate JournalNode from list.
        throw new UnsupportedOperationException("QJM reconnect deferred to Drop 2b");
    }

    @Override
    public void close() {
        closed = true;
        if (pollerThread != null) {
            pollerThread.interrupt();
            try { pollerThread.join(TimeUnit.SECONDS.toMillis(5)); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        queue.clear();
        log.info("QjmJournalNodeReader closed");
    }

    /** Factory producing {@link QjmJournalNodeReader} instances. */
    public static final Factory FACTORY =
            (jns, ns, conf) -> new QjmJournalNodeReader(jns, ns, conf);
}
