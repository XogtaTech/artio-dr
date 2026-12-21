// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;

/**
 * The WORM journal's integrity chain, shared by the Spark sinks that write
 * journals and the restore tool that reads them. artio-drd writes and reads
 * exactly the same format (internal/replication/journal_chain.go); a golden
 * vector in both test suites keeps them byte-identical.
 *
 * <p>Every line carries {@code chain_n = HMAC-SHA256(key, chain_{n-1} || entry)},
 * where {@code entry} is the line's JSON without its chain field and
 * {@code chain_0} is the journal object's name. The last line is a seal
 * ({@code {"op":"SEAL","alg":"HMAC-SHA256","keyId":…,"object":…,"entries":N}})
 * chained like any other. An edited, removed, inserted or reordered line, a
 * journal moved to another name, an empty journal and one cut short all fail
 * {@link #verify}, and nobody without the key can recompute the chain.
 *
 * <p>The key is its own vault-held secret, never one of the storage
 * credentials the writer uses. The chain makes tampering evident; only the
 * store's immutability policy (S3 Object Lock in compliance mode, an Azure
 * immutable blob policy, a GCS bucket lock) prevents a whole journal object
 * from being deleted.
 */
public final class WormJournalChain {

    /** The secret that holds the key, read from {@code NAME_FILE}. */
    public static final String KEY_SECRET = "ARTIO_DR_JOURNAL_HMAC_KEY";
    /** Shortest key accepted: 256 bits. */
    public static final int MIN_KEY_BYTES = 32;

    private static final String ALG = "HMAC-SHA256";
    private static final String SEAL = "SEAL";
    private static final String CHAIN_FIELD = ",\"chain\":\"";
    private static final String KEY_ID_CONTEXT = "artio-dr worm journal key id";
    private static final Set<String> SEAL_FIELDS = Set.of("op", "alg", "keyId", "object", "entries");
    private static final ObjectMapper JSON = new ObjectMapper();

    private WormJournalChain() {}

    /** A journal failed verification. */
    public static final class IntegrityException extends RuntimeException {
        private static final long serialVersionUID = 1L;

        public IntegrityException(String message) {
            super("WORM journal integrity check failed: " + message);
        }
    }

    /** Refuses a missing or short key; the message never carries the key. */
    public static void validateKey(byte[] key) {
        if (key == null || key.length == 0) {
            throw new IllegalArgumentException("the WORM journal needs an HMAC key: set "
                    + KEY_SECRET + "_FILE (or artio.dr.sink.wormJournalHmacKey, from the vault) to at least "
                    + MIN_KEY_BYTES + " bytes");
        }
        if (key.length < MIN_KEY_BYTES) {
            throw new IllegalArgumentException("the WORM journal key is " + key.length
                    + " bytes; at least " + MIN_KEY_BYTES + " are required");
        }
    }

    /**
     * Reads a key file (as a vault agent renders it), refusing one that is not
     * a regular file or that group or others can access; content is trimmed.
     */
    public static byte[] readKeyFile(java.nio.file.Path path) throws java.io.IOException {
        if (!java.nio.file.Files.isRegularFile(path)) {
            throw new java.io.IOException(KEY_SECRET + "_FILE: " + path + " is not a regular file");
        }
        java.nio.file.attribute.PosixFileAttributeView posix = java.nio.file.Files.getFileAttributeView(
                path, java.nio.file.attribute.PosixFileAttributeView.class);
        if (posix != null) {
            for (java.nio.file.attribute.PosixFilePermission p : posix.readAttributes().permissions()) {
                if (p.name().startsWith("GROUP_") || p.name().startsWith("OTHERS_")) {
                    throw new java.io.IOException(KEY_SECRET + "_FILE: " + path
                            + " is accessible to group or other; make it 0400 or 0600");
                }
            }
        }
        if (java.nio.file.Files.size(path) > 4096) {
            throw new java.io.IOException(KEY_SECRET + "_FILE: " + path + " is larger than a key should be");
        }
        byte[] key = new String(java.nio.file.Files.readAllBytes(path), StandardCharsets.UTF_8)
                .trim().getBytes(StandardCharsets.UTF_8);
        validateKey(key);
        return key;
    }

    /** Names a key without revealing it. */
    public static String keyId(byte[] key) {
        return HexFormat.of().formatHex(hmac(key, KEY_ID_CONTEXT.getBytes(StandardCharsets.UTF_8)), 0, 8);
    }

    private static byte[] hmac(byte[] key, byte[]... parts) {
        try {
            Mac mac = Mac.getInstance("HmacSHA256");
            mac.init(new SecretKeySpec(key, "HmacSHA256"));
            for (byte[] p : parts) mac.update(p);
            return mac.doFinal();
        } catch (GeneralSecurityException e) {
            throw new IllegalStateException("HmacSHA256 unavailable", e);
        }
    }

    private static String next(byte[] key, String previous, String entry) {
        return HexFormat.of().formatHex(hmac(key,
                previous.getBytes(StandardCharsets.UTF_8), entry.getBytes(StandardCharsets.UTF_8)));
    }

    private static String sealLine(String objectName, int entries, byte[] key) {
        return "{\"op\":\"SEAL\",\"alg\":\"" + ALG + "\",\"keyId\":\"" + keyId(key)
                + "\",\"object\":\"" + escape(objectName) + "\",\"entries\":" + entries + "}";
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    /**
     * Renders entries (one JSON object each) as a chained, sealed journal
     * body, newline-terminated.
     */
    public static String seal(String objectName, List<String> entries, byte[] key) {
        validateKey(key);
        StringBuilder body = new StringBuilder();
        String chain = objectName;
        List<String> all = new ArrayList<>(entries);
        all.add(sealLine(objectName, entries.size(), key));
        for (String entry : all) {
            chain = next(key, chain, entry);
            body.append(entry, 0, entry.length() - 1).append(CHAIN_FIELD).append(chain).append("\"}\n");
        }
        return body.toString();
    }

    /**
     * Verifies one journal object and returns its operation entries, without
     * chain fields and without the seal.
     *
     * @throws IntegrityException for an empty, cut-short, edited, reordered,
     *         renamed or differently-keyed journal
     * @throws IllegalArgumentException for a missing or short key
     */
    public static List<String> verify(String objectName, String body, byte[] key) {
        validateKey(key);
        if (body == null || body.isBlank()) {
            throw new IntegrityException("journal " + objectName + " is empty");
        }
        if (!body.endsWith("\n")) {
            throw new IntegrityException("journal " + objectName + " ends mid-line: it was cut short");
        }
        String[] lines = body.substring(0, body.length() - 1).split("\n", -1);
        List<String> entries = new ArrayList<>();
        String chain = objectName;
        for (int i = 0; i < lines.length; i++) {
            String line = lines[i];
            int cut = line.lastIndexOf(CHAIN_FIELD);
            if (cut <= 0 || !line.endsWith("\"}")) {
                throw new IntegrityException("journal " + objectName + " line " + (i + 1) + " carries no chain value");
            }
            String entry = line.substring(0, cut) + "}";
            String claimed = line.substring(cut + CHAIN_FIELD.length(), line.length() - 2);
            chain = next(key, chain, entry);
            if (!MessageDigest.isEqual(chain.getBytes(StandardCharsets.UTF_8),
                                       claimed.getBytes(StandardCharsets.UTF_8))) {
                throw new IntegrityException("journal " + objectName + " line " + (i + 1)
                        + " does not match the chain: the line was edited, removed, inserted or "
                        + "reordered, the object was renamed, or it was sealed with another key");
            }
            JsonNode node;
            try {
                node = JSON.readTree(entry);
            } catch (Exception e) {
                throw new IntegrityException("journal " + objectName + " line " + (i + 1) + " is not JSON");
            }
            if (node == null || !node.isObject()) {
                throw new IntegrityException("journal " + objectName + " line " + (i + 1) + " is not a JSON object");
            }
            boolean last = i == lines.length - 1;
            if (SEAL.equals(node.path("op").asText())) {
                if (!last) {
                    throw new IntegrityException("journal " + objectName + " has lines after its seal");
                }
                List<String> fields = new ArrayList<>();
                node.fieldNames().forEachRemaining(fields::add);
                if (!SEAL_FIELDS.equals(Set.copyOf(fields)) || fields.size() != SEAL_FIELDS.size()
                        || !ALG.equals(node.path("alg").asText())
                        || !objectName.equals(node.path("object").asText())
                        || !node.path("entries").isInt() || node.path("entries").asInt() != i
                        || !keyId(key).equals(node.path("keyId").asText())) {
                    throw new IntegrityException("journal " + objectName + " seal does not describe this journal");
                }
                return entries;
            }
            if (last) {
                throw new IntegrityException("journal " + objectName + " has no seal: it was cut short");
            }
            entries.add(entry);
        }
        throw new IntegrityException("journal " + objectName + " has no seal");
    }
}
