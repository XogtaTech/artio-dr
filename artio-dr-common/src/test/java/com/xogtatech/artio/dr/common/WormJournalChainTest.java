// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WormJournalChainTest {

    static final byte[] KEY = ("artio-dr-journal-test-key-" + "0123456789abcdef").getBytes(StandardCharsets.UTF_8);
    static final String NAME = "1700000000000-0011223344556677.jsonl";
    static final List<String> ENTRIES = List.of(
            "{\"op\":\"COPY\",\"txId\":1,\"logical\":\"/w/a\",\"physical\":\"w/a\",\"bytes\":1,\"sha256\":\"ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb\",\"ts\":1700000000000}",
            "{\"op\":\"DELETE\",\"txId\":2,\"logical\":\"/w/a\",\"bytes\":-1,\"ts\":1700000000001}");

    /** Identical to artio-drd's TestJournalGoldenVector: the two tiers share one format. */
    static final String GOLDEN =
            "{\"op\":\"COPY\",\"txId\":1,\"logical\":\"/w/a\",\"physical\":\"w/a\",\"bytes\":1,\"sha256\":\"ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb\",\"ts\":1700000000000,\"chain\":\"10f67ff48012b476525704d37875d2a65b641b9d22c50afed3db1a95cd4ceae4\"}\n"
          + "{\"op\":\"DELETE\",\"txId\":2,\"logical\":\"/w/a\",\"bytes\":-1,\"ts\":1700000000001,\"chain\":\"09f711ce63244fb0d73b0ec7649894b27997aded1bb9ca72be488b3c733c37d0\"}\n"
          + "{\"op\":\"SEAL\",\"alg\":\"HMAC-SHA256\",\"keyId\":\"a657b208020045b5\",\"object\":\"1700000000000-0011223344556677.jsonl\",\"entries\":2,\"chain\":\"edbb4fa8b667871ec785057f6b4d0ede27b37ed018d68175066e713c278155af\"}\n";

    @Test
    void sealMatchesTheGoDaemonByteForByte() {
        assertThat(WormJournalChain.seal(NAME, ENTRIES, KEY)).isEqualTo(GOLDEN);
        assertThat(WormJournalChain.verify(NAME, GOLDEN, KEY)).containsExactlyElementsOf(ENTRIES);
    }

    @Test
    void refusesMissingOrShortKey() {
        assertThatThrownBy(() -> WormJournalChain.seal(NAME, ENTRIES, null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WormJournalChain.seal(NAME, ENTRIES, "short".getBytes(StandardCharsets.UTF_8)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> WormJournalChain.verify(NAME, GOLDEN, new byte[0]))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void refusesEmpty() {
        for (String body : new String[] {"", "\n", "  \n"}) {
            assertThatThrownBy(() -> WormJournalChain.verify(NAME, body, KEY))
                    .isInstanceOf(WormJournalChain.IntegrityException.class);
        }
    }

    private static String join(List<String> lines) {
        return String.join("\n", lines) + "\n";
    }

    private static List<String> lines() {
        return Arrays.asList(GOLDEN.substring(0, GOLDEN.length() - 1).split("\n"));
    }

    @Test
    void refusesTruncation() {
        List<String> all = lines();
        assertRefused(join(all.subList(0, 2)));             // seal removed
        assertRefused(join(all.subList(0, 1)));             // entry and seal cut
        assertRefused(join(List.of(all.get(0), all.get(2)))); // middle entry removed
        assertRefused(join(all.subList(2, 3)));             // only the seal
        assertRefused(GOLDEN.substring(0, GOLDEN.length() - 20)); // cut mid-line
    }

    @Test
    void refusesForgeries() throws Exception {
        List<String> all = lines();
        // Edited and re-chained the old, unkeyed way.
        List<String> edited = new ArrayList<>(ENTRIES);
        edited.set(1, edited.get(1).replace("\"op\":\"DELETE\"", "\"op\":\"MKDIR\""));
        assertRefused(unkeyed(NAME, edited));
        // Re-sealed under another key.
        assertRefused(WormJournalChain.seal(NAME, edited,
                ("attacker-chosen-key-" + "0123456789abcdef").getBytes(StandardCharsets.UTF_8)));
        // Edited in place.
        List<String> inPlace = new ArrayList<>(all);
        inPlace.set(1, inPlace.get(1).replace("\"txId\":2", "\"txId\":9"));
        assertRefused(join(inPlace));
        // Reordered.
        assertRefused(join(List.of(all.get(1), all.get(0), all.get(2))));
        // Appended after the seal.
        assertRefused(GOLDEN + all.get(0) + "\n");
        // Another object's name.
        assertThatThrownBy(() -> WormJournalChain.verify("9-other.jsonl", GOLDEN, KEY))
                .isInstanceOf(WormJournalChain.IntegrityException.class);
    }

    private static void assertRefused(String body) {
        assertThatThrownBy(() -> WormJournalChain.verify(NAME, body, KEY))
                .isInstanceOf(WormJournalChain.IntegrityException.class);
    }

    /** The chain artio-dr wrote before the key: anyone with write access recomputes it. */
    private static String unkeyed(String name, List<String> entries) throws Exception {
        StringBuilder out = new StringBuilder();
        String chain = name;
        for (String e : entries) {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(chain.getBytes(StandardCharsets.UTF_8));
            md.update(e.getBytes(StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : md.digest()) hex.append(String.format("%02x", b));
            chain = hex.toString();
            out.append(e, 0, e.length() - 1).append(",\"chain\":\"").append(chain).append("\"}\n");
        }
        return out.toString();
    }
}
