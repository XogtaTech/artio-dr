// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.security;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsParameters;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.MessageDigest;
import java.util.Locale;
import java.util.Objects;

/**
 * The one rule for the daemon's own HTTP listeners (the admin API and the
 * Prometheus metrics endpoint): loopback by default; off loopback, TLS and an
 * authenticated client, by bearer token or by client certificate.
 */
public final class ListenerSecurity {

    private ListenerSecurity() {}

    /**
     * A listener's TLS: a PKCS#12 key store holding its certificate and key,
     * and optionally a PKCS#12 trust store whose CAs client certificates must
     * chain to, which makes it mutual TLS.
     */
    public record Tls(Path keyStore, char[] keyStorePassword, Path trustStore, char[] trustStorePassword) {
        public Tls {
            Objects.requireNonNull(keyStore, "keyStore");
        }

        public boolean mutual() {
            return trustStore != null;
        }
    }

    /** True for localhost, 127.0.0.0/8 and ::1. Names are not resolved. */
    public static boolean isLoopback(String host) {
        if (host == null) return false;
        String h = host.trim().toLowerCase(Locale.ROOT);
        if (h.startsWith("[") && h.endsWith("]")) h = h.substring(1, h.length() - 1);
        if (h.equals("localhost") || h.equals("::1") || h.equals("0:0:0:0:0:0:0:1")) return true;
        return h.matches("127\\.\\d{1,3}\\.\\d{1,3}\\.\\d{1,3}");
    }

    /**
     * Null when the posture is acceptable, else why it is not: off loopback a
     * listener needs TLS and client authentication (a token or mutual TLS).
     *
     * @param section  the config section, {@code admin} or {@code metrics}
     * @param what     what would be exposed, for the message
     * @param tokenEnv the environment variable naming the token file
     */
    public static String exposureProblem(String section, String what, String tokenEnv,
                                         String bindAddress, boolean tokenSet, Tls tls) {
        if (isLoopback(bindAddress)) return null;
        if (tls == null || (!tokenSet && !tls.mutual())) {
            return section + ".bindAddress " + bindAddress + " is not a loopback address, so " + what
                    + " would be reachable from the network: configure " + section + ".tls.keyStore, and "
                    + "authenticate clients with " + section + ".tls.trustStore (mutual TLS) or a bearer "
                    + "token in " + section + ".tokenFile (or " + tokenEnv + "); or bind 127.0.0.1";
        }
        return null;
    }

    /** The server-side TLS context for a listener. */
    public static SSLContext sslContext(Tls tls, String what) throws IOException {
        try {
            KeyStore keys = KeyStore.getInstance("PKCS12");
            try (InputStream in = Files.newInputStream(tls.keyStore())) {
                keys.load(in, tls.keyStorePassword());
            }
            KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            kmf.init(keys, tls.keyStorePassword());
            TrustManagerFactory tmf = null;
            if (tls.trustStore() != null) {
                KeyStore trust = KeyStore.getInstance("PKCS12");
                try (InputStream in = Files.newInputStream(tls.trustStore())) {
                    trust.load(in, tls.trustStorePassword());
                }
                tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(trust);
            }
            // TLS 1.3 named, not the generic "TLS"; configurator() pins the
            // handshake to TLSv1.3 and TLSv1.2.
            SSLContext context = SSLContext.getInstance("TLSv1.3");
            context.init(kmf.getKeyManagers(), tmf == null ? null : tmf.getTrustManagers(), null);
            return context;
        } catch (GeneralSecurityException e) {
            throw new IOException(what + " TLS: " + e.getMessage(), e);
        }
    }

    /** TLS 1.2 or 1.3, with client certificates required when the TLS is mutual. */
    public static HttpsConfigurator configurator(Tls tls, String what) throws IOException {
        SSLContext context = sslContext(tls, what);
        return new HttpsConfigurator(context) {
            @Override
            public void configure(HttpsParameters params) {
                SSLParameters parameters = context.getDefaultSSLParameters();
                parameters.setProtocols(new String[] {"TLSv1.3", "TLSv1.2"});
                parameters.setNeedClientAuth(tls.mutual());
                params.setSSLParameters(parameters);
            }
        };
    }

    /**
     * Whether an {@code Authorization} header carries {@code expected} as a
     * bearer token. Constant time in the token, so a wrong guess cannot be
     * told from a wrong byte.
     */
    public static boolean bearerMatches(String header, byte[] expected) {
        if (expected == null || header == null || !header.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return false;
        }
        byte[] given = header.substring(7).trim().getBytes(StandardCharsets.UTF_8);
        return MessageDigest.isEqual(given, expected);
    }
}
