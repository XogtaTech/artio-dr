// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import java.net.InetAddress;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * HTTPS_PROXY and NO_PROXY for the JVM, as its own proxy properties.
 *
 * <p>The JDK's HTTP clients ({@code java.net.http.HttpClient} without an
 * explicit proxy, {@code HttpURLConnection}, and so Hadoop's KMS and
 * JournalNode clients and the ABFS connector) read {@code https.proxyHost},
 * {@code https.proxyPort} and {@code http.nonProxyHosts}, never the
 * environment. An operator who sets only HTTPS_PROXY would otherwise get
 * direct connections from the JVM and proxied ones from the Go daemon. This
 * maps the variables onto those properties at startup, unless a property is
 * already set: an explicit {@code -D} always wins, and one that disagrees is
 * warned.
 *
 * <p>Always direct, whatever the variables say: loopback, link-local and
 * metadata addresses and the in-cluster Kubernetes API. TLS is end to end
 * through the proxy's CONNECT tunnel and verified against the destination's
 * name. The JDK sends no proxy credentials taken from a URL, so the user and
 * password of HTTPS_PROXY are dropped here and never logged.
 *
 * <p>Deliberately free of logging dependencies: callers log the
 * {@link Mapping#warnings()} and {@link Mapping#summary()}.
 */
public final class ProxyEnvironment {

    /** Destinations never sent to a proxy, as {@code http.nonProxyHosts} patterns. */
    public static final List<String> ALWAYS_DIRECT = List.of(
            "localhost", "*.localhost", "127.*", "[::1]", "0.0.0.0", "169.254.*", "[fe80:*",
            "metadata.google.internal", "[fd00:ec2::254]", "[fd00:ec2::23]");

    private static final Pattern CIDR =
            Pattern.compile("(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})/(\\d{1,2})");

    private ProxyEnvironment() {}

    /** A proxy, without its credentials. */
    public record Proxy(String host, int port, boolean hadCredentials) {
        private String bracketed() {
            return host.contains(":") ? "[" + host + "]" : host;
        }

        /** {@code http://host:port}, never with credentials. */
        public String url() {
            return "http://" + bracketed() + ":" + port;
        }

        /** For a log line: credentials shown as {@code ***}. */
        public String redacted() {
            return "http://" + (hadCredentials ? "***@" : "") + bracketed() + ":" + port;
        }

        /** What evidence records: {@code host:port}. */
        public String hostPort() {
            return bracketed() + ":" + port;
        }
    }

    /**
     * What the variables map to: the properties to set (each only when not
     * already set), the warnings to log, and the proxy itself.
     */
    public record Mapping(Optional<Proxy> proxy, String noProxy, Map<String, String> properties,
                          List<String> warnings) {
        /** The once-per-process statement of the proxy, or empty. */
        public Optional<String> summary() {
            return proxy.map(p -> "outbound HTTPS from this JVM goes through the proxy " + p.redacted()
                    + " (HTTPS_PROXY); NO_PROXY=" + (noProxy == null || noProxy.isBlank() ? "(unset)" : noProxy)
                    + ". The proxy chooses the address each proxied connection reaches; TLS is still end to end"
                    + " and verified against the destination's name, never the proxy's. Always direct: loopback,"
                    + " link-local and metadata addresses, and the in-cluster Kubernetes API.");
        }
    }

    /**
     * Parses a proxy value; null or blank is none. A malformed value is
     * refused, naming the variable and never repeating the value (it may hold
     * a password).
     */
    public static Optional<Proxy> parse(String name, String raw) {
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        String v = raw.trim();
        String withScheme = v.contains("://") ? v : "http://" + v;
        URI uri;
        try {
            uri = new URI(withScheme);
        } catch (URISyntaxException e) {
            throw refuse(name, "it does not parse as a URL");
        }
        if (uri.getScheme() == null || !uri.getScheme().equalsIgnoreCase("http")) {
            throw refuse(name, "the JVM reaches a proxy over http:// CONNECT only");
        }
        String host = uri.getHost();
        if (host == null || host.isEmpty()) {
            throw refuse(name, "it names no host, or its port is not a number");
        }
        if (withScheme.endsWith(":") || withScheme.endsWith(":/")) {
            throw refuse(name, "the port is empty");
        }
        int port = uri.getPort() == -1 ? 80 : uri.getPort();
        if (port < 1 || port > 65535) {
            throw refuse(name, "the port is not 1-65535");
        }
        String path = uri.getRawPath() == null ? "" : uri.getRawPath();
        if ((!path.isEmpty() && !path.equals("/")) || uri.getRawQuery() != null || uri.getRawFragment() != null) {
            throw refuse(name, "a proxy URL has no path, query or fragment");
        }
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        return Optional.of(new Proxy(host, port, uri.getRawUserInfo() != null));
    }

    private static IllegalArgumentException refuse(String name, String why) {
        return new IllegalArgumentException(
                name + " is not a valid proxy URL (http://host:port): " + why);
    }

    /**
     * The mapping for an environment and the JVM's current properties.
     *
     * @param env     the environment (HTTPS_PROXY, https_proxy, NO_PROXY,
     *                no_proxy, KUBERNETES_SERVICE_HOST)
     * @param current the current value of a system property, or null
     */
    public static Mapping plan(Function<String, String> env, Function<String, String> current) {
        String name = "HTTPS_PROXY";
        String raw = env.apply("HTTPS_PROXY");
        if (raw == null || raw.isBlank()) {
            name = "https_proxy";
            raw = env.apply("https_proxy");
        }
        Optional<Proxy> proxy = parse(name, raw);
        String noProxy = env.apply("NO_PROXY");
        if (noProxy == null || noProxy.isBlank()) {
            noProxy = env.apply("no_proxy");
        }
        if (proxy.isEmpty()) {
            return new Mapping(proxy, noProxy, Map.of(), List.of());
        }
        List<String> warnings = new ArrayList<>();
        Optional<String> patterns = nonProxyHosts(noProxy, env.apply("KUBERNETES_SERVICE_HOST"), warnings);
        if (patterns.isEmpty()) {
            // NO_PROXY=*: nothing is proxied.
            return new Mapping(Optional.empty(), noProxy, Map.of(), List.of());
        }
        Map<String, String> wanted = new LinkedHashMap<>();
        wanted.put("https.proxyHost", proxy.get().host());
        wanted.put("https.proxyPort", Integer.toString(proxy.get().port()));
        wanted.put("http.nonProxyHosts", patterns.get());
        Map<String, String> set = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : wanted.entrySet()) {
            String now = current.apply(e.getKey());
            if (now == null || now.isEmpty()) {
                set.put(e.getKey(), e.getValue());
            } else if (!now.equals(e.getValue())) {
                warnings.add("-D" + e.getKey() + "=" + now + " is set explicitly and wins over the value from "
                        + "HTTPS_PROXY/NO_PROXY (" + e.getValue() + ")");
            }
        }
        return new Mapping(proxy, noProxy, Collections.unmodifiableMap(set), List.copyOf(warnings));
    }

    /**
     * NO_PROXY as {@code http.nonProxyHosts} patterns, after the always-direct
     * ones; empty when NO_PROXY is {@code *}. An entry the JDK's patterns
     * cannot say (a CIDR range off an octet boundary) is warned and proxied.
     */
    static Optional<String> nonProxyHosts(String noProxy, String kubernetesHost, List<String> warnings) {
        Set<String> patterns = new LinkedHashSet<>(ALWAYS_DIRECT);
        if (kubernetesHost != null && !kubernetesHost.isBlank()) {
            String k = kubernetesHost.trim();
            patterns.add(k.contains(":") ? "[" + k + "]" : k);
        }
        if (noProxy != null) {
            for (String part : noProxy.split(",")) {
                String e = part.trim().toLowerCase(Locale.ROOT);
                if (e.isEmpty()) {
                    continue;
                }
                if (e.equals("*")) {
                    return Optional.empty();
                }
                Matcher m = CIDR.matcher(e);
                if (m.matches()) {
                    String a = m.group(1), b = m.group(2), c = m.group(3), d = m.group(4);
                    switch (m.group(5)) {
                        case "8" -> patterns.add(a + ".*");
                        case "16" -> patterns.add(a + "." + b + ".*");
                        case "24" -> patterns.add(a + "." + b + "." + c + ".*");
                        case "32" -> patterns.add(a + "." + b + "." + c + "." + d);
                        default -> warnings.add("NO_PROXY entry " + e + " cannot be expressed as http.nonProxyHosts;"
                                + " the JVM sends it to the proxy (name the range on octet boundaries)");
                    }
                    continue;
                }
                if (e.startsWith("[") || e.chars().filter(ch -> ch == ':').count() > 1) {
                    String inner = e.startsWith("[") ? e.substring(1, Math.max(1, e.indexOf(']'))) : e;
                    patterns.add("[" + inner + "]");
                    continue;
                }
                String host = e.replaceAll(":\\d+$", "");
                if (host.startsWith("*")) {
                    host = host.substring(1);
                }
                if (host.startsWith(".")) {
                    patterns.add("*" + host);
                    patterns.add(host.substring(1));
                } else {
                    patterns.add(host);
                    patterns.add("*." + host);
                }
            }
        }
        return Optional.of(String.join("|", patterns));
    }

    /**
     * Whether NO_PROXY (or the always-direct rule) keeps a host off the proxy:
     * for clients configured per destination rather than through the JVM's
     * properties (Hadoop's s3a and gcs connectors).
     */
    public static boolean bypassed(String host, String noProxy, String kubernetesHost) {
        if (host == null || host.isBlank()) {
            return true;
        }
        String h = host.trim().toLowerCase(Locale.ROOT);
        if (h.startsWith("[") && h.endsWith("]")) {
            h = h.substring(1, h.length() - 1);
        }
        if (h.endsWith(".")) {
            h = h.substring(0, h.length() - 1);
        }
        if (h.equals("localhost") || h.endsWith(".localhost") || h.equals("metadata.google.internal")
                || (kubernetesHost != null && h.equals(kubernetesHost.trim().toLowerCase(Locale.ROOT)))) {
            return true;
        }
        InetAddress ip = literal(h);
        if (ip != null && (ip.isLoopbackAddress() || ip.isLinkLocalAddress() || ip.isAnyLocalAddress()
                || h.equals("fd00:ec2::254") || h.equals("fd00:ec2::23"))) {
            return true;
        }
        if (noProxy == null) {
            return false;
        }
        for (String part : noProxy.split(",")) {
            String e = part.trim().toLowerCase(Locale.ROOT);
            if (e.isEmpty()) {
                continue;
            }
            if (e.equals("*")) {
                return true;
            }
            Matcher m = CIDR.matcher(e);
            if (m.matches()) {
                if (ip != null && ip.getAddress().length == 4 && inRange(ip, e)) {
                    return true;
                }
                continue;
            }
            String name = e.replaceAll(":\\d+$", "");
            if (name.startsWith("*")) {
                name = name.substring(1);
            }
            if (name.startsWith(".") ? h.endsWith(name) : (h.equals(name) || h.endsWith("." + name))) {
                return true;
            }
        }
        return false;
    }

    private static boolean inRange(InetAddress ip, String cidr) {
        String[] parts = cidr.split("/");
        InetAddress base = literal(parts[0]);
        int bits = Integer.parseInt(parts[1]);
        if (base == null || bits > 32) {
            return false;
        }
        int a = toInt(ip.getAddress()), b = toInt(base.getAddress());
        int mask = bits == 0 ? 0 : -1 << (32 - bits);
        return (a & mask) == (b & mask);
    }

    private static int toInt(byte[] b) {
        return ((b[0] & 0xff) << 24) | ((b[1] & 0xff) << 16) | ((b[2] & 0xff) << 8) | (b[3] & 0xff);
    }

    /** An IP literal, never resolving a name. */
    private static InetAddress literal(String h) {
        boolean v4 = h.matches("\\d{1,3}(\\.\\d{1,3}){3}");
        boolean v6 = h.indexOf(':') >= 0 && h.matches("[0-9a-f:.%a-z]+");
        if (!v4 && !v6) {
            return null;
        }
        try {
            return InetAddress.getByName(h);
        } catch (UnknownHostException e) {
            return null;
        }
    }

    private static Mapping applied;

    /**
     * Applies the mapping from the process environment to this JVM's system
     * properties, once per process. Throws {@link IllegalArgumentException}
     * for a malformed proxy value.
     */
    public static synchronized Mapping applyToSystemProperties() {
        if (applied == null) {
            Mapping mapping = plan(System::getenv, System::getProperty);
            mapping.properties().forEach(System::setProperty);
            applied = mapping;
        }
        return applied;
    }

    /**
     * Spark conf entries that carry the mapping to executors, whose
     * environment is the cluster's and not this process's: the proxy
     * without credentials, and NO_PROXY, as executor environment variables.
     * Each is set only when the user has not set it.
     */
    public static Map<String, String> sparkExecutorConf(Mapping mapping, Function<String, String> sparkConf) {
        Map<String, String> out = new LinkedHashMap<>();
        if (mapping.proxy().isEmpty()) {
            return out;
        }
        putIfUnset(out, sparkConf, "spark.executorEnv.HTTPS_PROXY", mapping.proxy().get().url());
        if (mapping.noProxy() != null && !mapping.noProxy().isBlank()) {
            putIfUnset(out, sparkConf, "spark.executorEnv.NO_PROXY", mapping.noProxy());
        }
        return out;
    }

    private static void putIfUnset(Map<String, String> out, Function<String, String> conf, String key, String value) {
        String now = conf.apply(key);
        if (now == null || now.isEmpty()) {
            out.put(key, value);
        }
    }
}
