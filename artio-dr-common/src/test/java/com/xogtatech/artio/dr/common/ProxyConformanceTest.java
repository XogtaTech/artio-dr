// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

/**
 * The proxy rule against docs/proxy-conformance.json, a copy of
 * artio-ingest's (ci/check.sh fails when the copy differs): the test vectors
 * every implementation in the estate passes (artio-ingest docs/PROXY.md).
 * Each case goes through {@link ProxyEnvironment.RuleSelector}, the selector
 * the JVM's clients ask.
 */
class ProxyConformanceTest {

    private static final String RUNTIME = "jvm";

    private static JsonNode spec() throws IOException {
        Path dir = Path.of("").toAbsolutePath();
        while (dir != null) {
            Path f = dir.resolve("docs").resolve("proxy-conformance.json");
            if (Files.isRegularFile(f)) {
                return new ObjectMapper().readTree(f.toFile());
            }
            dir = dir.getParent();
        }
        throw new IOException("docs/proxy-conformance.json not found above the module");
    }

    @Test
    void theRuntimeReachesProxiesOverTheSchemesTheSpecNames() throws IOException {
        List<String> want = new ArrayList<>();
        spec().path("runtimes").path(RUNTIME).path("proxy_schemes").forEach(n -> want.add(n.asText()));
        assertThat(ProxyEnvironment.SCHEMES).isEqualTo(want);
    }

    @TestFactory
    Stream<DynamicTest> conformance() throws IOException {
        JsonNode cases = spec().path("cases");
        assertThat(cases.size()).isPositive();
        List<DynamicTest> tests = new ArrayList<>();
        cases.forEach(c -> tests.add(DynamicTest.dynamicTest(c.path("name").asText(), () -> check(c))));
        return tests.stream();
    }

    private static void check(JsonNode c) {
        Map<String, String> env = new HashMap<>();
        c.path("env").fields().forEachRemaining(e -> env.put(e.getKey(), e.getValue().asText()));
        String want = c.path("expect_by_runtime").has(RUNTIME)
                ? c.path("expect_by_runtime").path(RUNTIME).asText() : c.path("expect").asText();
        ProxyEnvironment.Config config;
        try {
            config = ProxyEnvironment.load(env::get);
        } catch (IllegalArgumentException e) {
            String msg = e.getMessage();
            if (c.has("must_not_contain")) {
                assertThat(msg).doesNotContain(c.path("must_not_contain").asText());
            }
            if (!want.startsWith("refused ")) {
                fail("refused (" + msg + "); want " + want);
            }
            assertThat(msg).contains(want.substring("refused ".length()));
            return;
        }
        List<java.net.Proxy> chosen = new ProxyEnvironment.RuleSelector(config).select(URI.create(c.path("url").asText()));
        assertThat(chosen).hasSize(1);
        String got = "direct";
        if (chosen.get(0).type() == java.net.Proxy.Type.HTTP) {
            InetSocketAddress a = (InetSocketAddress) chosen.get(0).address();
            String host = a.getHostString().contains(":") ? "[" + a.getHostString() + "]" : a.getHostString();
            got = "proxy http://" + host + ":" + a.getPort();
        }
        assertThat(got).isEqualTo(want);
        if (c.has("record")) {
            Optional<String> want2 = c.path("record").isNull() ? Optional.empty() : Optional.of(c.path("record").asText());
            assertThat(config.record()).isEqualTo(want2);
        }
    }
}
