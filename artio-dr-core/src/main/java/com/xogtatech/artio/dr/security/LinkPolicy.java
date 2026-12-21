// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import com.xogtatech.artio.dr.admin.AdminHttpServer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.util.Locale;
import java.util.Map;

/**
 * The rule for Artio DR's own links (Vault, here): https, certificate and
 * hostname verified by the JDK. Plain http is refused, except to a loopback
 * address when {@code ARTIO_ALLOW_LOOPBACK_HTTP=1} is set for development,
 * which is logged as a warning.
 */
public final class LinkPolicy {

    private static final Logger log = LoggerFactory.getLogger(LinkPolicy.class);

    public static final String ENV = "ARTIO_ALLOW_LOOPBACK_HTTP";

    private LinkPolicy() {}

    /** Checks {@code url} against the process environment. */
    public static void check(String what, String url) {
        check(what, url, System.getenv());
    }

    /** Checks {@code url}; throws IllegalArgumentException naming {@code what}. */
    public static void check(String what, String url, Map<String, String> env) {
        URI uri;
        try {
            uri = URI.create(url.trim());
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(what + " is not a URL: " + e.getMessage(), e);
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (scheme.equals("https")) {
            return;
        }
        if (!scheme.equals("http")) {
            throw new IllegalArgumentException(what + " must be an https URL, not " + url);
        }
        if (!AdminHttpServer.isLoopback(uri.getHost())) {
            throw new IllegalArgumentException(what + " must use https: " + uri.getHost()
                    + " would receive it in clear across the network (plain http is accepted only to a "
                    + "loopback address, for development, with " + ENV + "=1)");
        }
        String allow = env.getOrDefault(ENV, "").trim().toLowerCase(Locale.ROOT);
        if (!(allow.equals("1") || allow.equals("true") || allow.equals("yes"))) {
            throw new IllegalArgumentException(what + " must use https; plain http to the loopback address "
                    + uri.getHost() + " is accepted only for development, with " + ENV + "=1");
        }
        log.warn("{} uses plain http to {} because {} is set: development only, never in production",
                what, uri.getHost(), ENV);
    }
}
