// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.sink;

import com.xogtatech.artio.dr.common.HmsEvent;
import com.xogtatech.artio.dr.hms.HmsClient;
import com.xogtatech.artio.dr.stream.HmsEventStream;
import org.apache.hadoop.hive.metastore.api.NotificationEvent;
import org.apache.hadoop.hive.metastore.api.Table;

import java.util.ArrayList;
import java.util.List;

/**
 * DR's metastore path for an Iceberg table: reads the source metastore's
 * notification log for database {@code lake} from an event id on, and
 * replays it through the HMS sink into the target, with the given location
 * rewrite. Run by run.sh in DR's own JVM (Java 17, the daemon JAR).
 *
 * <p>Args: source URI, target URI, first event id, source prefix, target
 * prefix.
 */
public final class IcebergReplay {
    public static void main(String[] a) throws Exception {
        String source = a[0], target = a[1];
        long from = Long.parseLong(a[2]);
        LocationRewrite rw = LocationRewrite.prefix(a[3], a[4]);
        List<HmsEvent> events = new ArrayList<>();
        List<String> kinds = new ArrayList<>();
        try (HmsClient src = HmsClient.connect(source)) {
            for (NotificationEvent ne : src.getNextNotification(from, 1000).getEvents()) {
                if (!"lake".equalsIgnoreCase(ne.getDbName())) continue;
                events.add(HmsEventStream.translate(ne));
                kinds.add(ne.getEventType());
            }
        }
        HmsMetadataSink sink = new HmsMetadataSink("iceberg", target, rw, new ThriftHmsReplayer(target, rw));
        try {
            for (HmsEvent e : events) sink.replay(e, new ArrayList<>());
        } finally {
            sink.close();
        }
        try (HmsClient dst = HmsClient.connect(target)) {
            Table t = dst.getTable("lake", "events");
            String type = t.getParameters().get("table_type");
            String metadata = t.getParameters().get("metadata_location");
            if (!"ICEBERG".equalsIgnoreCase(type) || metadata == null || !metadata.startsWith(a[4])) {
                throw new AssertionError("replica table_type=" + type + " metadata_location=" + metadata);
            }
            System.out.println("ICEBERG_REPLAY=PASS " + kinds.size() + " events " + kinds + " -> " + target
                    + " table_type=" + type + " metadata_location=" + metadata + " location=" + t.getSd().getLocation());
        }
    }
}
