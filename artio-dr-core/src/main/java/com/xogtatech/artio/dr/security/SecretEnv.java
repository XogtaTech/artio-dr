// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFileAttributeView;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Reads a secret from the file named by {@code NAME_FILE}, and refuses it from
 * the plain environment variable {@code NAME} unless the operator opted in —
 * the same rule, switches and messages as the Go daemon's
 * {@code internal/secretenv}, Artio Keyring and Artio Custody.
 *
 * <p>The opt-in is {@code -allow-env-secrets} on the command line or
 * {@code ARTIO_ALLOW_ENV_SECRETS=1}. {@code -require-secret-files} and
 * {@code ARTIO_REQUIRE_SECRET_FILES} are aliases of the default and win over
 * the opt-in when both are set. Under the opt-in each variable read is warned
 * about once. A JVM cannot remove a variable from its own environment, so the
 * file is the only form that keeps the secret out of
 * {@code /proc/<pid>/environ}.
 */
public final class SecretEnv {

    private static final Logger log = LoggerFactory.getLogger(SecretEnv.class);

    public static final String FILE_SUFFIX = "_FILE";
    public static final String ALLOW_ENV = "ARTIO_ALLOW_ENV_SECRETS";
    public static final String ALLOW_FLAG = "allow-env-secrets";
    public static final String REQUIRE_ENV = "ARTIO_REQUIRE_SECRET_FILES";
    public static final String REQUIRE_FLAG = "require-secret-files";
    private static final long MAX_FILE_BYTES = 64 * 1024;
    private static final Pattern PLACEHOLDER = Pattern.compile("\\$\\{([A-Za-z_][A-Za-z0-9_]*)}");

    private static volatile boolean allowFlag;
    private static volatile boolean requireFlag;
    private static final Set<String> WARNED = ConcurrentHashMap.newKeySet();

    private SecretEnv() {}

    /** Records the command-line switches; the daemon's main calls this. */
    public static void setFlags(boolean allow, boolean require) {
        allowFlag = allow;
        requireFlag = require;
    }

    /**
     * Strict unless the operator opted in, and strict whenever the require
     * switch is set. An unrecognisable value is an error, not a guess.
     */
    public static boolean strict(Map<String, String> env, boolean require, boolean allow) {
        boolean requireEnv = parse(env, REQUIRE_ENV);
        boolean allowEnv = parse(env, ALLOW_ENV);
        if (require || requireEnv) {
            return true;
        }
        return !(allow || allowEnv);
    }

    /** The process's mode, from its environment and the recorded flags. */
    public static boolean processStrict() {
        return strict(System.getenv(), requireFlag, allowFlag);
    }

    private static boolean parse(Map<String, String> env, String name) {
        String v = env.get(name);
        if (v == null || v.isBlank()) {
            return false;
        }
        switch (v.trim().toLowerCase(Locale.ROOT)) {
            case "1": case "t": case "true": case "yes": case "on":
                return true;
            case "0": case "f": case "false": case "no": case "off":
                return false;
            default:
                throw new IllegalArgumentException(name + "=\"" + v.trim()
                        + "\" is not a boolean; use 1 or 0");
        }
    }

    /**
     * The secret {@code name}: the contents of {@code NAME_FILE}, or the value
     * of {@code NAME} when {@code strict} is false. Null when neither is set.
     *
     * @throws IllegalArgumentException naming the variable, its file form and
     *         the opt-in when the environment form is refused, or when both
     *         forms are set; never carrying the value
     */
    public static String read(Map<String, String> env, String name, boolean strict) throws IOException {
        String path = env.get(name + FILE_SUFFIX);
        String value = env.get(name);
        boolean fromFile = path != null && !path.isEmpty();
        boolean fromVar = value != null && !value.isEmpty();
        if (fromFile && fromVar) {
            throw new IllegalArgumentException("set either " + name + " or " + name + FILE_SUFFIX
                    + ", not both");
        }
        if (fromFile) {
            return readFile(Path.of(path), name + FILE_SUFFIX);
        }
        if (!fromVar) {
            return null;
        }
        if (strict) {
            throw new IllegalArgumentException(refusal(name));
        }
        if (WARNED.add(name)) {
            log.warn(name + " was read from the environment, where anything that can read this "
                    + "process's environment can read it too; it was accepted only because -"
                    + ALLOW_FLAG + " or " + ALLOW_ENV + " is set. Set " + name + FILE_SUFFIX
                    + " naming an owner-only file instead");
        }
        return value.trim();
    }

    /**
     * Replaces each {@code ${NAME}} in {@code text}, a secret written into the
     * config, with the secret {@code NAME} as {@link #read} returns it: the
     * contents of {@code NAME_FILE}, or {@code NAME} itself only when
     * {@code strict} is false. Text without a placeholder is returned as it
     * is, so a literal value or a resolved {@code vault:} placeholder passes
     * through. Only the braced form is a placeholder.
     *
     * @throws IllegalArgumentException when a named secret is set in neither
     *         form, is refused, or is set in both; the message names the
     *         variable and never carries a value
     */
    public static String expand(Map<String, String> env, String text, boolean strict) throws IOException {
        if (text == null || text.indexOf("${") < 0) {
            return text;
        }
        Matcher m = PLACEHOLDER.matcher(text);
        StringBuilder out = new StringBuilder();
        while (m.find()) {
            String name = m.group(1);
            String value = read(env, name, strict);
            if (value == null) {
                throw new IllegalArgumentException("${" + name + "} names a secret that is not set: "
                        + "set " + name + FILE_SUFFIX + " to the path of an owner-only file holding it");
            }
            m.appendReplacement(out, Matcher.quoteReplacement(value));
        }
        m.appendTail(out);
        return out.toString();
    }

    /** The refusal message for {@code name}. */
    public static String refusal(String name) {
        return name + " is set in the environment, and secrets are read from files by default: "
                + "put it in a file owned by the service user (mode 0400) and set " + name
                + FILE_SUFFIX + " to its path, or opt in to environment secrets with -"
                + ALLOW_FLAG + " (or " + ALLOW_ENV + "=1)";
    }

    /**
     * Reads a secret file, refusing one that is not a regular file or that
     * its group or others can access; the content is trimmed.
     */
    public static String readSecretFile(Path path, String what) throws IOException {
        return readFile(path, what);
    }

    private static String readFile(Path path, String what) throws IOException {
        if (!Files.isRegularFile(path)) {
            throw new IOException(what + ": " + path + " is not a regular file");
        }
        PosixFileAttributeView posix = Files.getFileAttributeView(path, PosixFileAttributeView.class);
        if (posix != null) {
            Set<PosixFilePermission> perms = posix.readAttributes().permissions();
            for (PosixFilePermission p : perms) {
                if (p.name().startsWith("GROUP_") || p.name().startsWith("OTHERS_")) {
                    throw new IOException(what + ": " + path + " is accessible to group or other; "
                            + "make it 0400 or 0600 and owned by the service user");
                }
            }
        }
        if (Files.size(path) > MAX_FILE_BYTES) {
            throw new IOException(what + ": " + path + " is larger than a secret should be");
        }
        return new String(Files.readAllBytes(path), StandardCharsets.UTF_8).trim();
    }
}
