// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ProxyEnvironmentTest {

    private static ProxyEnvironment.Mapping plan(Map<String, String> env, Map<String, String> props) {
        return ProxyEnvironment.plan(env::get, props::get);
    }

    @Test
    void theProxyMapsOntoTheJvmProperties() {
        ProxyEnvironment.Mapping m = plan(Map.of(
                "HTTPS_PROXY", "http://ops:pa55word@proxy.corp:3128",
                "NO_PROXY", ".corp.example,vault.local:8200,10.0.0.0/8",
                "KUBERNETES_SERVICE_HOST", "10.96.0.1"), Map.of());
        assertThat(m.properties()).containsEntry("https.proxyHost", "proxy.corp")
                .containsEntry("https.proxyPort", "3128");
        List<String> hosts = List.of(m.properties().get("http.nonProxyHosts").split("\\|"));
        // NO_PROXY in the JDK's pattern language...
        assertThat(hosts).contains("*.corp.example", "corp.example", "vault.local", "*.vault.local", "10.*");
        // ...after what is always direct: loopback, link-local, metadata, the in-cluster API.
        assertThat(hosts).contains("localhost", "127.*", "[::1]", "169.254.*", "metadata.google.internal",
                "[fd00:ec2::254]", "10.96.0.1");
        assertThat(m.properties().values()).noneMatch(v -> v.contains("pa55word"));
        assertThat(m.summary()).hasValueSatisfying(s -> assertThat(s)
                .contains("http://***@proxy.corp:3128", "NO_PROXY=.corp.example", "chooses the address",
                        "verified against the destination")
                .doesNotContain("pa55word").doesNotContain("ops:"));
        assertThat(m.proxy()).hasValueSatisfying(p -> assertThat(p.hostPort()).isEqualTo("proxy.corp:3128"));
    }

    @Test
    void lowerCaseVariablesAreReadAndNoProxyStarMeansNone() {
        assertThat(plan(Map.of("https_proxy", "proxy.corp:3128"), Map.of()).properties())
                .containsEntry("https.proxyHost", "proxy.corp");
        ProxyEnvironment.Mapping none = plan(Map.of("HTTPS_PROXY", "proxy.corp:3128", "no_proxy", "*"), Map.of());
        assertThat(none.properties()).isEmpty();
        assertThat(none.proxy()).isEmpty();
        assertThat(plan(Map.of(), Map.of()).properties()).isEmpty();
        assertThat(plan(Map.of(), Map.of()).summary()).isEmpty();
    }

    @Test
    void anExplicitPropertyWinsAndADisagreementIsWarned() {
        ProxyEnvironment.Mapping m = plan(Map.of("HTTPS_PROXY", "http://proxy.corp:3128"),
                Map.of("https.proxyHost", "other.corp"));
        assertThat(m.properties()).doesNotContainKey("https.proxyHost").containsEntry("https.proxyPort", "3128");
        assertThat(m.warnings()).anyMatch(w -> w.contains("-Dhttps.proxyHost=other.corp is set explicitly and wins"));
        ProxyEnvironment.Mapping agreeing = plan(Map.of("HTTPS_PROXY", "http://proxy.corp:3128"),
                Map.of("https.proxyHost", "proxy.corp"));
        assertThat(agreeing.properties()).doesNotContainKey("https.proxyHost");
        assertThat(agreeing.warnings()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://", "http://proxy.corp:99999", "http://proxy.corp:port", "https://proxy.corp:443",
            "socks5://proxy.corp:1080", "http://proxy.corp:3128/path", "http://ops:pa55word@proxy.corp:0",
            "http://proxy.corp:"})
    void aMalformedProxyIsRefusedNamingTheVariable(String value) {
        assertThatThrownBy(() -> plan(Map.of("HTTPS_PROXY", value), Map.of()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageStartingWith("HTTPS_PROXY is not a valid proxy URL")
                .hasMessageNotContaining("pa55word");
        assertThatThrownBy(() -> plan(Map.of("https_proxy", value), Map.of()))
                .hasMessageStartingWith("https_proxy is not a valid proxy URL");
    }

    @Test
    void bypassedFollowsNoProxyAndKeepsHostLocalDestinationsDirect() {
        String noProxy = ".internal.corp,minio.corp:9000,10.0.0.0/8";
        assertThat(ProxyEnvironment.bypassed("a.internal.corp", noProxy, null)).isTrue();
        assertThat(ProxyEnvironment.bypassed("minio.corp", noProxy, null)).isTrue();
        assertThat(ProxyEnvironment.bypassed("10.20.30.40", noProxy, null)).isTrue();
        assertThat(ProxyEnvironment.bypassed("s3.amazonaws.com", noProxy, null)).isFalse();
        assertThat(ProxyEnvironment.bypassed("11.0.0.1", noProxy, null)).isFalse();
        for (String host : List.of("169.254.169.254", "169.254.170.2", "metadata.google.internal", "127.0.0.1",
                "localhost", "[::1]", "fd00:ec2::254", "10.96.0.1")) {
            assertThat(ProxyEnvironment.bypassed(host, "", "10.96.0.1")).as(host).isTrue();
        }
        assertThat(ProxyEnvironment.bypassed("storage.googleapis.com", "*", null)).isTrue();
    }

    @Test
    void executorsGetTheProxyWithoutCredentialsUnlessTheOperatorSetIt() {
        ProxyEnvironment.Mapping m = plan(Map.of("HTTPS_PROXY", "http://ops:pa55word@proxy.corp:3128",
                "NO_PROXY", "minio.corp"), Map.of());
        Map<String, String> conf = new HashMap<>();
        assertThat(ProxyEnvironment.sparkExecutorConf(m, conf::get))
                .containsEntry("spark.executorEnv.HTTPS_PROXY", "http://proxy.corp:3128")
                .containsEntry("spark.executorEnv.NO_PROXY", "minio.corp");
        conf.put("spark.executorEnv.HTTPS_PROXY", "http://executor-proxy:8080");
        assertThat(ProxyEnvironment.sparkExecutorConf(m, conf::get))
                .doesNotContainKey("spark.executorEnv.HTTPS_PROXY");
        assertThat(ProxyEnvironment.sparkExecutorConf(plan(Map.of(), Map.of()), conf::get)).isEmpty();
    }
}
