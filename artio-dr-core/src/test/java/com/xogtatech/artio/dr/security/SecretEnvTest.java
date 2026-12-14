// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SecretEnvTest {

    @TempDir
    Path dir;

    private Path secretFile(String value, String perms) throws Exception {
        Path p = dir.resolve("secret-" + perms);
        Files.writeString(p, value);
        Files.setPosixFilePermissions(p, PosixFilePermissions.fromString(perms));
        return p;
    }

    @Test
    void defaultIsStrictAndAllowOptsOut() {
        assertThat(SecretEnv.strict(Map.of(), false, false)).isTrue();
        assertThat(SecretEnv.strict(Map.of(), false, true)).isFalse();
        assertThat(SecretEnv.strict(Map.of("ARTIO_ALLOW_ENV_SECRETS", "1"), false, false)).isFalse();
        assertThat(SecretEnv.strict(Map.of("ARTIO_REQUIRE_SECRET_FILES", "0"), false, false)).isTrue();
    }

    @Test
    void requireWinsOverAllow() {
        assertThat(SecretEnv.strict(Map.of(), true, true)).isTrue();
        assertThat(SecretEnv.strict(Map.of("ARTIO_REQUIRE_SECRET_FILES", "yes",
                "ARTIO_ALLOW_ENV_SECRETS", "1"), false, false)).isTrue();
    }

    @Test
    void unrecognisableValueIsAnError() {
        assertThatThrownBy(() -> SecretEnv.strict(Map.of("ARTIO_ALLOW_ENV_SECRETS", "maybe"), false, false))
                .hasMessageContaining("is not a boolean");
    }

    @Test
    void defaultRefusesTheEnvironmentNamingFileAndOptIn() {
        Map<String, String> env = Map.of("ARTIO_DR_ADMIN_TOKEN", "value-never-printed");
        assertThatThrownBy(() -> SecretEnv.read(env, "ARTIO_DR_ADMIN_TOKEN", true))
                .hasMessageContaining("ARTIO_DR_ADMIN_TOKEN_FILE")
                .hasMessageContaining("-allow-env-secrets")
                .hasMessageContaining("ARTIO_ALLOW_ENV_SECRETS=1")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("value-never-printed"));
    }

    @Test
    void optInAllows() throws Exception {
        assertThat(SecretEnv.read(Map.of("ARTIO_DR_ADMIN_TOKEN", " tok "), "ARTIO_DR_ADMIN_TOKEN", false))
                .isEqualTo("tok");
    }

    @Test
    void fileWinsInEveryMode() throws Exception {
        Path p = secretFile("from-file\n", "r--------");
        Map<String, String> env = Map.of("ARTIO_DR_ADMIN_TOKEN_FILE", p.toString());
        assertThat(SecretEnv.read(env, "ARTIO_DR_ADMIN_TOKEN", true)).isEqualTo("from-file");
        assertThat(SecretEnv.read(env, "ARTIO_DR_ADMIN_TOKEN", false)).isEqualTo("from-file");
    }

    @Test
    void bothFormsAndOpenFilesAreRefused() throws Exception {
        Path p = secretFile("x", "rw-------");
        assertThatThrownBy(() -> SecretEnv.read(Map.of("T", "y", "T_FILE", p.toString()), "T", false))
                .hasMessageContaining("not both");
        Path open = secretFile("x", "rw-r--r--");
        assertThatThrownBy(() -> SecretEnv.read(Map.of("T_FILE", open.toString()), "T", true))
                .hasMessageContaining("group or other");
    }

    @Test
    void unsetIsNull() throws Exception {
        assertThat(SecretEnv.read(Map.of(), "T", true)).isNull();
    }

    @Test
    void expandReadsEachPlaceholderFromItsFile() throws Exception {
        Path f = secretFile("s3cr$t\\1\n", "rw-------");
        Map<String, String> env = Map.of("ARTIO_DR_DB_PASSWORD_FILE", f.toString());
        assertThat(SecretEnv.expand(env, "${ARTIO_DR_DB_PASSWORD}", true)).isEqualTo("s3cr$t\\1");
        assertThat(SecretEnv.expand(env, "pre-${ARTIO_DR_DB_PASSWORD}-post", true))
                .isEqualTo("pre-s3cr$t\\1-post");
    }

    @Test
    void expandLeavesTextWithoutPlaceholders() throws Exception {
        assertThat(SecretEnv.expand(Map.of(), "plain", true)).isEqualTo("plain");
        assertThat(SecretEnv.expand(Map.of(), "$NOT_BRACED", true)).isEqualTo("$NOT_BRACED");
        assertThat(SecretEnv.expand(Map.of(), null, true)).isNull();
    }

    @Test
    void expandRefusesAnUnsetOrEnvironmentSecret() {
        assertThatThrownBy(() -> SecretEnv.expand(Map.of(), "${ARTIO_DR_DB_PASSWORD}", true))
                .hasMessageContaining("ARTIO_DR_DB_PASSWORD_FILE");
        Map<String, String> env = Map.of("ARTIO_DR_DB_PASSWORD", "value-never-printed");
        assertThatThrownBy(() -> SecretEnv.expand(env, "${ARTIO_DR_DB_PASSWORD}", true))
                .hasMessageContaining("-allow-env-secrets")
                .satisfies(e -> assertThat(e.getMessage()).doesNotContain("value-never-printed"));
    }
}
