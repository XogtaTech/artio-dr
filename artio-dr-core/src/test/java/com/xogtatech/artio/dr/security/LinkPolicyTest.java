// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Vault hands out credentials: https only, loopback http only for development. */
class LinkPolicyTest {

    @Test
    void httpsIsAccepted() {
        assertThatCode(() -> LinkPolicy.check("vault.addr", "https://vault.example.com:8200", Map.of()))
                .doesNotThrowAnyException();
    }

    @Test
    void plainHttpIsRefusedExceptLoopbackUnderTheDevelopmentSwitch() {
        assertThatThrownBy(() -> LinkPolicy.check("vault.addr", "http://vault.example.com:8200", Map.of()))
                .hasMessageContaining("must use https");
        assertThatThrownBy(() -> LinkPolicy.check("vault.addr", "http://127.0.0.1:8200", Map.of()))
                .hasMessageContaining(LinkPolicy.ENV);
        assertThatThrownBy(() -> LinkPolicy.check("vault.addr", "http://vault.example.com:8200",
                Map.of(LinkPolicy.ENV, "1"))).hasMessageContaining("must use https");
        assertThatCode(() -> LinkPolicy.check("vault.addr", "http://127.0.0.1:8200", Map.of(LinkPolicy.ENV, "1")))
                .doesNotThrowAnyException();
        assertThatThrownBy(() -> LinkPolicy.check("vault.addr", "ftp://vault.example.com", Map.of()))
                .hasMessageContaining("https URL");
    }
}
