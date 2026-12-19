// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.dispatch;

import com.xogtatech.artio.dr.common.CopyCompletion;
import com.xogtatech.artio.dr.common.CopyTask;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.api.java.function.FlatMapFunction;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * The daemon's Spark dispatch against a real Spark standalone cluster, run by
 * run.sh. This JVM is the daemon's: Java 17, the daemon JAR, and the Spark
 * release under test on the classpath, exactly as the daemon runs as a
 * client-mode driver on an edge node. The executors are separate JVMs on the
 * worker, on the Java release under test (8, 11 or 17).
 *
 * <p>It does what {@code SparkCopyDispatcher.dispatchToSpark} does: the copy
 * engine's partition function through {@link SparkSinkBridge}, the path
 * groups parallelized as {@code List<List<CopyTask>>} (Java-serialized to the
 * executors), {@code mapPartitions}, {@code collect}. The HDFS sink copies
 * between two trees of a volume the driver and the worker share.
 *
 * <p>Args: master URL, the copy engine JAR for the executors, the expected
 * Spark version.
 */
public final class SparkDispatchCheck {
    public static void main(String[] args) throws Exception {
        String master = args[0];
        String engineJar = args[1];
        String expectedSpark = args[2];
        Path src = Paths.get("/data/src");
        Path dst = Paths.get("/data/dst");

        // Files to copy, a stale target file to delete, and a target path
        // that a rename moves.
        Random random = new Random(7);
        List<CopyTask> tasks = new ArrayList<>();
        long txId = 100;
        for (int i = 0; i < 24; i++) {
            Path file = src.resolve("sales.db/orders/dt=2026-12-19/part-" + i + ".parquet");
            Files.createDirectories(file.getParent());
            byte[] body = new byte[4096 + random.nextInt(65536)];
            random.nextBytes(body);
            Files.write(file, body);
            // blockHosts non-empty: the list travels to the executors.
            tasks.add(new CopyTask(txId++, CopyTask.Op.COPY, "file:" + file, null, body.length,
                    Arrays.asList("worker", "worker-2"), "sales.orders/dt=2026-12-19", "sales", "orders",
                    "dt=2026-12-19"));
        }
        Path stale = dst.resolve("sales.db/orders/dt=2026-12-18/old.parquet");
        Files.createDirectories(stale.getParent());
        Files.write(stale, new byte[]{1, 2, 3});
        tasks.add(new CopyTask(txId++, CopyTask.Op.DELETE,
                "file:" + src.resolve("sales.db/orders/dt=2026-12-18/old.parquet"), null, -1,
                new ArrayList<>(), "sales.orders/dt=2026-12-18", "sales", "orders", "dt=2026-12-18"));

        Map<String, String> sparkConf = new HashMap<>();
        sparkConf.put("spark.jars", engineJar);
        sparkConf.put("spark.driver.host", "driver");
        sparkConf.put("spark.driver.bindAddress", "0.0.0.0");
        sparkConf.put("spark.ui.enabled", "false");
        sparkConf.put("spark.executor.memory", "512m");
        sparkConf.put("spark.cores.max", "2");
        SparkContextHolder holder = new SparkContextHolder("artio-dr-spark-compat", master, "client",
                3_600_000L, sparkConf);
        holder.start();
        try {
            JavaSparkContext sc = holder.get();
            if (!sc.version().equals(expectedSpark)) {
                throw new AssertionError("driver runs Spark " + sc.version() + ", expected " + expectedSpark);
            }
            Map<String, String> sink = new HashMap<>();
            sink.put("name", "dr");
            sink.put("kind", "HDFS");
            sink.put("namenode", "file:" + dst);
            sink.put("sourcePrefix", "file:" + src);
            sink.put("allowPlaintextCopy", "true");
            FlatMapFunction<Iterator<List<CopyTask>>, CopyCompletion> fn =
                    SparkSinkBridge.createPartitionFunction(Arrays.asList(sink), 4);
            if (fn == null) {
                throw new AssertionError("the copy engine is not on the driver classpath");
            }
            List<List<CopyTask>> groups = new ArrayList<>();
            for (CopyTask t : tasks) {
                groups.add(new ArrayList<>(Arrays.asList(t)));
            }
            holder.beginJob();
            List<CopyCompletion> completions;
            try {
                completions = sc.parallelize(groups, 4).mapPartitions(fn).collect();
            } finally {
                holder.endJob();
            }

            int ok = 0;
            for (CopyCompletion c : completions) {
                if (c.getStatus() != CopyCompletion.Status.OK) {
                    throw new AssertionError("task " + c.getTxId() + " " + c.getStatus() + ": " + c.getErrorMessage());
                }
                ok++;
            }
            if (ok != tasks.size()) {
                throw new AssertionError(ok + " completions for " + tasks.size() + " tasks");
            }
            long bytes = 0;
            for (CopyTask t : tasks) {
                if (t.getOp() != CopyTask.Op.COPY) continue;
                Path from = Paths.get(t.getSrcPath().substring("file:".length()));
                Path to = dst.resolve(src.relativize(from));
                byte[] a = Files.readAllBytes(from);
                byte[] b = Files.readAllBytes(to);
                if (!Arrays.equals(a, b)) {
                    throw new AssertionError(to + " differs from " + from);
                }
                bytes += b.length;
            }
            if (Files.exists(stale)) {
                throw new AssertionError("DELETE did not remove " + stale);
            }
            int executors = sc.sc().getExecutorMemoryStatus().size() - 1;
            System.out.println("SPARK_COMPAT=PASS spark=" + sc.version() + " driverJava="
                    + System.getProperty("java.version") + " executors=" + executors
                    + " tasks=" + tasks.size() + " copied=" + bytes + "B (" + (tasks.size() - 1)
                    + " files byte-identical, 1 delete)");
        } finally {
            holder.stop();
        }
    }
}
