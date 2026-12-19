// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.hms;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.zip.GZIPInputStream;

/**
 * Turns a metastore notification body into the JSON it carries.
 *
 * <p>Hive 3.1 writes the JSON itself ({@code messageFormat} {@code
 * json-0.2}), as does Hive 4 configured with {@code JSONMessageEncoder}.
 * Hive 4's default encoder, {@code GzipJSONMessageEncoder}, writes the same
 * JSON gzipped and Base64-encoded, with {@code messageFormat} {@code
 * gzip(json-2.0)}. Every later stage —
 * the location rewrite, the ACID guard and both replayers — reads the JSON,
 * so {@code HmsEventStream} decodes each body once, here.
 */
public final class NotificationBodies {

    /** The prefix of {@code gzip(...)} message formats. */
    private static final String GZIP_FORMAT = "gzip(";
    /** Base64 of the gzip magic bytes 1f 8b 08: how a gzip body starts. */
    private static final String GZIP_BASE64_MAGIC = "H4sI";
    /** Refuses a body that inflates past this, rather than exhausting the heap. */
    private static final int MAX_JSON_BYTES = 256 * 1024 * 1024;

    private NotificationBodies() {}

    /**
     * The JSON a notification carries.
     *
     * @param messageFormat the event's {@code messageFormat}; may be null
     *                      (older metastores and tests leave it unset), in
     *                      which case a body that is Base64 gzip is still
     *                      recognised by its magic bytes
     * @param message       the event's {@code message}
     * @throws IllegalArgumentException if the format says gzip and the body
     *                                  is not Base64 gzip, or it inflates past
     *                                  256 MiB
     */
    public static String json(String messageFormat, String message) {
        if (message == null) return null;
        boolean gzipFormat = messageFormat != null && messageFormat.startsWith(GZIP_FORMAT);
        if (!gzipFormat && !message.startsWith(GZIP_BASE64_MAGIC)) {
            return message;
        }
        byte[] compressed;
        try {
            compressed = Base64.getMimeDecoder().decode(message);
        } catch (IllegalArgumentException e) {
            if (!gzipFormat) return message;
            throw new IllegalArgumentException("notification body in " + messageFormat + " is not Base64", e);
        }
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
            byte[] json = in.readNBytes(MAX_JSON_BYTES + 1);
            if (json.length > MAX_JSON_BYTES) {
                throw new IllegalArgumentException("notification body inflates past " + MAX_JSON_BYTES + " bytes");
            }
            return new String(json, StandardCharsets.UTF_8);
        } catch (IOException e) {
            if (!gzipFormat) return message;
            throw new IllegalArgumentException("notification body in " + messageFormat + " is not gzip", e);
        }
    }
}
