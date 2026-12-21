// Copyright 2026 Xogta Technologies Limited
// SPDX-License-Identifier: BUSL-1.1
// Licensed under the Business Source License 1.1; see LICENSE at the repository root.
package com.xogtatech.artio.dr.common;

import java.io.IOException;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ProxySelector;
import java.net.SocketAddress;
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
import java.util.regex.Pattern;

/**
 * HTTPS_PROXY, HTTP_PROXY and NO_PROXY for the JVM.
 *
 * <p>The rule is artio-ingest's docs/PROXY.md, and docs/proxy-conformance.json
 * (a copy of artio-ingest's, diff-checked by ci/check.sh) is its test
 * vectors, which {@link Config} passes. In short: an https or wss destination
 * uses HTTPS_PROXY, an http or ws one HTTP_PROXY (HTTP_PROXY never carries an
 * https destination; ALL_PROXY is not read); each is read upper case first,
 * an empty value is unset, and both spellings set to different values is
 * refused. The JVM reaches a proxy over {@code http://} only (its HTTP proxy
 * is reached in clear and SOCKS is another mechanism), so any other scheme is
 * refused at startup, naming the variable, even when no destination would
 * use it. A missing port is 80. NO_PROXY entries are {@code *}, a name (itself
 * and its subdomains), {@code .name} or {@code *.name} (subdomains only), an
 * IP address, a CIDR, and a name or address with {@code :port}, the port
 * honoured; a name never matches an IP literal, and a malformed entry is
 * refused. Always direct, whatever the variables say: loopback, link-local
 * and metadata addresses and names, and the in-cluster Kubernetes API.
 *
 * <p>The JDK's HTTP clients ({@code java.net.http.HttpClient} without an
 * explicit proxy, {@code HttpURLConnection}, and so Hadoop's KMS and
 * JournalNode clients and the ABFS connector) ask the default
 * {@link ProxySelector}, never the environment. At startup
 * {@link #applyToSystemProperties()} installs {@link RuleSelector}, the rule
 * above exactly, as that default, unless the JVM was given
 * {@code -Dhttps.proxyHost} or {@code -Dhttp.proxyHost} (an explicit
 * {@code -D} wins). It also sets {@code https.proxyHost}, {@code https.proxyPort},
 * {@code http.proxyHost}, {@code http.proxyPort} and
 * {@code http.nonProxyHosts} where unset, for libraries that read those
 * properties themselves; NO_PROXY entries that pattern language cannot say
 * (a port, a CIDR off an octet boundary, an IPv6 range) are left out there,
 * so such a library sends them to the proxy, and are warned.
 *
 * <p>TLS is end to end through the proxy's CONNECT tunnel and verified
 * against the destination's name. The JDK sends no proxy credentials taken
 * from a URL, so the user and password are dropped here and never logged.
 *
 * <p>Deliberately free of logging dependencies: callers log the
 * {@link Mapping#warnings()} and {@link Mapping#summary()}.
 */
public final class ProxyEnvironment {

    /** The proxy URL schemes this runtime reaches a proxy over. */
    public static final List<String> SCHEMES = List.of("http");

    /** What is never proxied, for messages and docs. */
    public static final String ALWAYS_DIRECT_HOSTS = "loopback, link-local and cloud metadata (169.254.0.0/16,"
            + " fe80::/10, metadata.google.internal, fd00:ec2::254, fd00:ec2::23), the in-cluster Kubernetes API";

    /** Destinations never sent to a proxy, as {@code http.nonProxyHosts} patterns. */
    public static final List<String> ALWAYS_DIRECT = List.of(
            "localhost", "*.localhost", "127.*", "[::1]", "169.254.*", "[fe80:*",
            "metadata.google.internal", "[fd00:ec2::254]", "[fd00:ec2::23]",
            "kubernetes.default", "kubernetes.default.svc", "kubernetes.default.svc.*");

    private static final Map<String, Integer> DEFAULT_PORTS =
            Map.of("http", 80, "ws", 80, "https", 443, "wss", 443, "socks5", 1080, "socks5h", 1080);
    private static final Set<String> ALWAYS_DIRECT_NAMES =
            Set.of("localhost", "metadata.google.internal", "kubernetes.default", "kubernetes.default.svc");
    private static final Pattern LABEL = Pattern.compile("[a-z0-9_-]+");
    private static final Pattern DIGITS = Pattern.compile("[0-9]+");
    private static final Pattern V4 = Pattern.compile("(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})\\.(\\d{1,3})");
    private static final Pattern V6 = Pattern.compile("[0-9a-f:.]+");
    private static final InetAddress[] METADATA = {literal("fd00:ec2::254"), literal("fd00:ec2::23")};

    private ProxyEnvironment() {}

    /** A proxy, without its credentials. The JVM reaches it over http://. */
    public record Proxy(String host, int port, boolean hadCredentials) {
        private String bracketed() {
            return host.contains(":") ? "[" + host + "]" : host;
        }

        /** {@code http://host:port}, never with credentials. */
        public String url() {
            return "http://" + bracketed() + ":" + port;
        }

        /** For a log line or a record: credentials shown as {@code REDACTED}. */
        public String redacted() {
            return "http://" + (hadCredentials ? "REDACTED@" : "") + bracketed() + ":" + port;
        }

        /** {@code host:port}. */
        public String hostPort() {
            return bracketed() + ":" + port;
        }
    }

    /** One NO_PROXY entry: an address range, or a name suffix, optionally on one port. */
    record Matcher(byte[] network, int bits, String suffix, boolean matchHost, int port, String entry) {
        boolean matches(String host, int destPort, InetAddress ip) {
            if (port != 0 && port != destPort) {
                return false;
            }
            if (network != null) {
                return ip != null && inRange(ip.getAddress(), network, bits);
            }
            if (ip != null) {
                return false; // a name never matches an address
            }
            return host.endsWith(suffix) || (matchHost && host.equals(suffix.substring(1)));
        }
    }

    /** One reading of the proxy variables: the rule itself. */
    public static final class Config {
        private final String httpsName;
        private final String httpName;
        private final Optional<Proxy> https;
        private final Optional<Proxy> http;
        private final String noProxyRaw;
        private final boolean noProxyAll;
        private final List<Matcher> noProxy;
        private final String kubernetesHost;

        private Config(String httpsName, Optional<Proxy> https, String httpName, Optional<Proxy> http,
                       String noProxyRaw, boolean noProxyAll, List<Matcher> noProxy, String kubernetesHost) {
            this.httpsName = httpsName;
            this.https = https;
            this.httpName = httpName;
            this.http = http;
            this.noProxyRaw = noProxyRaw;
            this.noProxyAll = noProxyAll;
            this.noProxy = noProxy;
            this.kubernetesHost = kubernetesHost;
        }

        /** The proxy for https and wss destinations. */
        public Optional<Proxy> https() {
            return https;
        }

        /** The proxy for http and ws destinations. */
        public Optional<Proxy> http() {
            return http;
        }

        /** NO_PROXY as it was set, or empty. */
        public String noProxy() {
            return noProxyRaw;
        }

        /** Whether any proxy is set. */
        public boolean configured() {
            return https.isPresent() || http.isPresent();
        }

        /** The proxy a request to {@code uri} goes through, or empty for direct. */
        public Optional<Proxy> proxyFor(URI uri) {
            if (uri == null || uri.getScheme() == null) {
                return Optional.empty();
            }
            String scheme = uri.getScheme().toLowerCase(Locale.ROOT);
            Optional<Proxy> p = switch (scheme) {
                case "https", "wss" -> https;
                case "http", "ws" -> http;
                default -> Optional.empty();
            };
            String host = hostOf(uri);
            if (p.isEmpty() || host == null) {
                return Optional.empty();
            }
            int port = uri.getPort() == -1 ? DEFAULT_PORTS.get(scheme) : uri.getPort();
            if (alwaysDirect(host) || bypassed(host, port)) {
                return Optional.empty();
            }
            return p;
        }

        /** The proxy a request to {@code url} goes through, or empty for direct. */
        public Optional<Proxy> proxyFor(String url) {
            try {
                return proxyFor(new URI(url));
            } catch (URISyntaxException e) {
                return Optional.empty();
            }
        }

        /** Whether {@code host} is one that is never proxied. */
        public boolean alwaysDirect(String host) {
            String h = normHost(host);
            if (h.isEmpty() || ALWAYS_DIRECT_NAMES.contains(h) || h.endsWith(".localhost")
                    || h.startsWith("kubernetes.default.svc.")) {
                return true;
            }
            InetAddress ip = literal(h);
            if (!kubernetesHost.isEmpty()) {
                if (h.equals(kubernetesHost)) {
                    return true;
                }
                InetAddress k = literal(kubernetesHost);
                if (k != null && k.equals(ip)) {
                    return true;
                }
            }
            if (ip == null) {
                // 2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518:
                // not an address to the URL parser, but one to a resolver
                // that reads the host as inet_aton does.
                ip = inetAton(h);
            }
            if (ip == null) {
                return false;
            }
            ip = nat64(ip);
            if (ip.isLoopbackAddress() || ip.isLinkLocalAddress()) {
                return true;
            }
            for (InetAddress m : METADATA) {
                if (m.equals(ip)) {
                    return true;
                }
            }
            return false;
        }

        /** Whether NO_PROXY names {@code host} on {@code port}. */
        public boolean bypassed(String host, int port) {
            if (noProxyAll) {
                return true;
            }
            String h = normHost(host);
            InetAddress ip = literal(h);
            for (Matcher m : noProxy) {
                if (m.matches(h, port, ip)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * The proxy as a run records it: redacted, both as
         * {@code https:<a> http:<b>} when they differ; empty when none is set.
         */
        public Optional<String> record() {
            if (https.isPresent() && http.isPresent()) {
                String hs = https.get().redacted();
                String h = http.get().redacted();
                return Optional.of(hs.equals(h) ? hs : "https:" + hs + " http:" + h);
            }
            return https.or(() -> http).map(Proxy::redacted);
        }
    }

    /** The JVM's default proxy selector following {@link Config} exactly. */
    public static final class RuleSelector extends ProxySelector {
        private final Config config;

        public RuleSelector(Config config) {
            this.config = config;
        }

        @Override
        public List<java.net.Proxy> select(URI uri) {
            if (uri == null) {
                throw new IllegalArgumentException("uri");
            }
            // HttpURLConnection asks with the "socket" scheme for a raw
            // connection; that is never proxied over HTTP.
            Optional<Proxy> p = config.proxyFor(uri);
            if (p.isEmpty()) {
                return List.of(java.net.Proxy.NO_PROXY);
            }
            return List.of(new java.net.Proxy(java.net.Proxy.Type.HTTP,
                    InetSocketAddress.createUnresolved(p.get().host(), p.get().port())));
        }

        @Override
        public void connectFailed(URI uri, SocketAddress sa, IOException ioe) {
            // No fallback: a request that cannot reach its proxy fails.
        }
    }

    /**
     * What the variables map to: the rule, the properties to set (each only
     * when not already set), whether the rule's selector is to be the JVM's
     * default, the warnings to log, and the HTTPS proxy.
     */
    public record Mapping(Config config, Optional<Proxy> proxy, String noProxy, Map<String, String> properties,
                          boolean selector, List<String> warnings) {
        /** The proxy as a run records it, or empty. */
        public Optional<String> record() {
            return config.record();
        }

        /** The once-per-process statement of the proxy, or empty. */
        public Optional<String> summary() {
            if (!config.configured()) {
                return Optional.empty();
            }
            List<String> via = new ArrayList<>();
            config.https.ifPresent(p -> via.add("https:// through " + p.redacted() + " (" + config.httpsName + ")"));
            config.http.ifPresent(p -> via.add("http:// through " + p.redacted() + " (" + config.httpName + ")"));
            return Optional.of("outbound HTTP from this JVM goes through a proxy: " + String.join("; ", via)
                    + "; NO_PROXY=" + (noProxy == null || noProxy.isBlank() ? "(unset)" : noProxy)
                    + ". The proxy chooses the address each proxied connection reaches; TLS is still end to end"
                    + " and verified against the destination's name, never the proxy's. Always direct: "
                    + ALWAYS_DIRECT_HOSTS + ".");
        }
    }

    /**
     * Reads the variables through {@code env}. Throws
     * {@link IllegalArgumentException} for one that is not usable, naming the
     * variable and never repeating the value (it may hold a password).
     */
    public static Config load(Function<String, String> env) {
        String[] https = pick(env, "HTTPS_PROXY");
        Optional<Proxy> httpsProxy = parse(https[0], https[1]);
        String[] http = pick(env, "HTTP_PROXY");
        Optional<Proxy> httpProxy = parse(http[0], http[1]);
        String[] np = pick(env, "NO_PROXY");
        List<Matcher> matchers = new ArrayList<>();
        boolean all = parseNoProxy(np[0], np[1], matchers);
        String k8s = env.apply("KUBERNETES_SERVICE_HOST");
        return new Config(https[0], httpsProxy, http[0], httpProxy, np[1], all, List.copyOf(matchers),
                normHost(k8s == null ? "" : k8s));
    }

    /**
     * One variable, the upper-case spelling first; an empty one is unset.
     * Both spellings set to different values is refused: tools disagree on
     * which wins, so neither is guessed.
     */
    private static String[] pick(Function<String, String> env, String upper) {
        String lower = upper.toLowerCase(Locale.ROOT);
        String u = env.apply(upper) == null ? "" : env.apply(upper).strip();
        String l = env.apply(lower) == null ? "" : env.apply(lower).strip();
        if (!u.isEmpty() && !l.isEmpty() && !u.equals(l)) {
            throw new IllegalArgumentException(upper + " and " + lower
                    + " are both set and differ; set one of them, or both to the same value");
        }
        if (!u.isEmpty()) {
            return new String[] {upper, u};
        }
        if (!l.isEmpty()) {
            return new String[] {lower, l};
        }
        return new String[] {upper, ""};
    }

    /**
     * Parses a proxy value; null or blank is none. A value that is not usable
     * is refused, naming the variable and never repeating the value.
     */
    public static Optional<Proxy> parse(String name, String raw) {
        if (raw == null || raw.isBlank()) {
            return Optional.empty();
        }
        String v = raw.strip();
        if (v.chars().anyMatch(Character::isWhitespace)) {
            throw refuse(name, "it contains white space");
        }
        String withScheme = v.contains("://") ? v : "http://" + v;
        URI uri;
        try {
            uri = new URI(withScheme);
        } catch (URISyntaxException e) {
            throw refuse(name, "it does not parse as a URL");
        }
        String scheme = uri.getScheme() == null ? "" : uri.getScheme().toLowerCase(Locale.ROOT);
        if (!SCHEMES.contains(scheme)) {
            throw refuse(name, "scheme \"" + scheme + "\" is not one this client reaches a proxy over ("
                    + String.join(", ", SCHEMES) + "): the JVM reaches its HTTP proxy in clear, with TLS to the"
                    + " destination inside the tunnel");
        }
        String host = uri.getHost();
        if (host == null || host.isEmpty()) {
            throw refuse(name, "it names no host, or its port is not a number from 1 to 65535");
        }
        String authority = uri.getRawAuthority() == null ? "" : uri.getRawAuthority();
        if (authority.endsWith(":")) {
            throw refuse(name, "the port is empty");
        }
        int port = uri.getPort() == -1 ? DEFAULT_PORTS.get(scheme) : uri.getPort();
        if (port < 1 || port > 65535) {
            throw refuse(name, "the port is not a number from 1 to 65535");
        }
        String path = uri.getRawPath() == null ? "" : uri.getRawPath();
        if (!path.isEmpty() && !path.equals("/")) {
            throw refuse(name, "a proxy URL has no path");
        }
        if (uri.getRawQuery() != null || uri.getRawFragment() != null || withScheme.contains("?")
                || withScheme.contains("#")) {
            throw refuse(name, "a proxy URL has no query or fragment");
        }
        host = host.toLowerCase(Locale.ROOT);
        if (host.startsWith("[") && host.endsWith("]")) {
            host = host.substring(1, host.length() - 1);
        }
        return Optional.of(new Proxy(host, port, uri.getRawUserInfo() != null));
    }

    private static IllegalArgumentException refuse(String name, String why) {
        return new IllegalArgumentException(name + " is not a valid proxy URL (" + why
                + "); set it to http://host:port or unset it");
    }

    /** Parses NO_PROXY into {@code out}; true when it is {@code *}. */
    private static boolean parseNoProxy(String name, String raw, List<Matcher> out) {
        if (raw == null || raw.isEmpty()) {
            return false;
        }
        boolean all = false;
        String[] entries = raw.split(",", -1);
        for (int i = 0; i < entries.length; i++) {
            String p = entries[i].strip().toLowerCase(Locale.ROOT);
            if (p.isEmpty()) {
                continue;
            }
            if (p.equals("*")) {
                all = true;
                continue;
            }
            String[] reason = new String[1];
            Matcher m = parseEntry(p, reason);
            if (m == null) {
                throw new IllegalArgumentException(name + " entry " + (i + 1) + " of " + entries.length
                        + " is not usable (" + reason[0] + "); an entry is *, a name, .name, *.name, an IP address"
                        + " or a CIDR, a name or address optionally with :port; fix or remove it");
            }
            out.add(m);
        }
        return all;
    }

    private static Matcher parseEntry(String p, String[] reason) {
        if (p.contains("/")) {
            Matcher m = cidr(p);
            if (m == null) {
                reason[0] = "a / that is not a CIDR (an entry is not a URL or a path)";
            }
            return m;
        }
        for (char c : p.toCharArray()) {
            if (Character.isWhitespace(c) || c == '@' || c == '?' || c == '#') {
                reason[0] = "white space or a character a host name does not have";
                return null;
            }
        }
        InetAddress ip = literal(p);
        if (ip != null) {
            return address(ip, 0, p);
        }
        String host = p;
        int port = 0;
        if (p.startsWith("[")) {
            int close = p.indexOf(']');
            if (close < 0) {
                reason[0] = "an unclosed [";
                return null;
            }
            host = p.substring(1, close);
            String rest = p.substring(close + 1);
            if (!rest.isEmpty()) {
                if (!rest.startsWith(":")) {
                    reason[0] = "brackets around something that is not an IPv6 address";
                    return null;
                }
                port = entryPort(rest.substring(1), reason);
                if (port == 0) {
                    return null;
                }
            }
            ip = literal(host);
            if (!(ip instanceof Inet6Address) || host.contains("%") || !host.contains(":")) {
                reason[0] = "brackets around something that is not an IPv6 address";
                return null;
            }
            return address(ip, port, p);
        }
        int colon = p.lastIndexOf(':');
        if (colon >= 0) {
            host = p.substring(0, colon);
            port = entryPort(p.substring(colon + 1), reason);
            if (port == 0) {
                return null;
            }
        }
        ip = literal(host);
        if (ip != null) {
            return address(ip, port, p);
        }
        if (host.endsWith(".")) {
            host = host.substring(0, host.length() - 1);
        }
        boolean matchHost = true;
        if (host.startsWith("*.")) {
            host = host.substring(2);
            matchHost = false;
        } else if (host.startsWith(".")) {
            host = host.substring(1);
            matchHost = false;
        }
        String why = nameReason(host);
        if (why != null) {
            reason[0] = why;
            return null;
        }
        return new Matcher(null, 0, "." + host, matchHost, port, p);
    }

    private static Matcher address(InetAddress ip, int port, String entry) {
        byte[] b = ip.getAddress();
        return new Matcher(b, b.length * 8, null, false, port, entry);
    }

    private static Matcher cidr(String p) {
        int slash = p.indexOf('/');
        String base = p.substring(0, slash);
        String bits = p.substring(slash + 1);
        if (!DIGITS.matcher(bits).matches() || bits.length() > 3) {
            return null;
        }
        InetAddress ip = literal(base);
        if (ip == null) {
            return null;
        }
        byte[] b = ip.getAddress();
        int n = Integer.parseInt(bits);
        if (n > b.length * 8) {
            return null;
        }
        return new Matcher(b, n, null, false, 0, p);
    }

    /** A NO_PROXY port, 1 to 65535; 0 with {@code reason} set when it is not one. */
    private static int entryPort(String s, String[] reason) {
        if (s.isEmpty()) {
            reason[0] = "an empty port";
            return 0;
        }
        if (!DIGITS.matcher(s).matches()) {
            reason[0] = "a port that is not a number";
            return 0;
        }
        String t = s.replaceFirst("^0+(?=.)", "");
        int n = t.length() > 5 ? 0 : Integer.parseInt(t);
        if (n < 1 || n > 65535) {
            reason[0] = "a port outside 1 to 65535";
            return 0;
        }
        return n;
    }

    private static String nameReason(String name) {
        if (name.isEmpty()) {
            return "no host";
        }
        String[] labels = name.split("\\.", -1);
        for (String l : labels) {
            if (l.isEmpty()) {
                return "an empty label";
            }
            if (!LABEL.matcher(l).matches()) {
                return l.contains("*") ? "a * that is not a leading *." : "a character a host name does not have";
            }
        }
        if (DIGITS.matcher(labels[labels.length - 1]).matches()) {
            return "a partial IP address (use a CIDR)";
        }
        return null;
    }

    private static boolean inRange(byte[] ip, byte[] network, int bits) {
        if (ip.length != network.length) {
            return false;
        }
        int full = bits / 8;
        for (int i = 0; i < full; i++) {
            if (ip[i] != network[i]) {
                return false;
            }
        }
        int rest = bits % 8;
        if (rest == 0) {
            return true;
        }
        int mask = (0xff << (8 - rest)) & 0xff;
        return (ip[full] & mask) == (network[full] & mask);
    }

    /** A host as compared: lower case, brackets, any %-encoded or plain zone and a trailing dot dropped. */
    private static String normHost(String h) {
        String s = h.strip().toLowerCase(Locale.ROOT);
        if (s.startsWith("[") && s.endsWith("]")) {
            s = s.substring(1, s.length() - 1);
        }
        int zone = s.indexOf('%');
        if (zone >= 0 && s.contains(":")) {
            s = s.substring(0, zone);
        }
        return s.endsWith(".") ? s.substring(0, s.length() - 1) : s;
    }

    /** The host of a destination URI, or null. */
    private static String hostOf(URI uri) {
        String h = uri.getHost();
        if (h == null) {
            // An IPv6 literal with a zone (fe80::1%25eth0) is a registry
            // authority to java.net.URI: take the host from it.
            String a = uri.getRawAuthority();
            if (a == null) {
                return null;
            }
            a = a.substring(a.lastIndexOf('@') + 1);
            if (a.startsWith("[")) {
                int close = a.indexOf(']');
                return close < 0 ? null : a.substring(0, close + 1);
            }
            int colon = a.lastIndexOf(':');
            return colon < 0 ? a : a.substring(0, colon);
        }
        return h;
    }

    private static final java.util.regex.Pattern ATON_PART =
            java.util.regex.Pattern.compile("0[xX][0-9a-fA-F]+|0[0-7]*|[1-9][0-9]*");

    /**
     * {@code host} as inet_aton reads it: one to four parts, each decimal, 0x
     * hex or 0-led octal, the last filling the remaining bytes; null for a name.
     */
    static InetAddress inetAton(String host) {
        String[] parts = host.split("\\.", -1);
        if (parts.length > 4) {
            return null;
        }
        java.math.BigInteger[] vals = new java.math.BigInteger[parts.length];
        for (int i = 0; i < parts.length; i++) {
            String p = parts[i];
            if (!ATON_PART.matcher(p).matches()) {
                return null;
            }
            if (p.length() > 2 && (p.charAt(1) == 'x' || p.charAt(1) == 'X')) {
                vals[i] = new java.math.BigInteger(p.substring(2), 16);
            } else if (p.length() > 1 && p.charAt(0) == '0') {
                vals[i] = new java.math.BigInteger(p.substring(1), 8);
            } else {
                vals[i] = new java.math.BigInteger(p);
            }
        }
        java.math.BigInteger byteMax = java.math.BigInteger.valueOf(0xff);
        long n = 0;
        for (int i = 0; i < vals.length - 1; i++) {
            if (vals[i].compareTo(byteMax) > 0) {
                return null;
            }
            n |= vals[i].longValue() << (8 * (3 - i));
        }
        java.math.BigInteger last = vals[vals.length - 1];
        if (last.compareTo(java.math.BigInteger.ONE.shiftLeft(8 * (5 - vals.length))) >= 0) {
            return null;
        }
        n |= last.longValue();
        try {
            return InetAddress.getByAddress(new byte[] {(byte) (n >> 24), (byte) (n >> 16), (byte) (n >> 8), (byte) n});
        } catch (UnknownHostException e) {
            return null;
        }
    }

    private static final byte[] NAT64_PREFIX = {0, 0x64, (byte) 0xff, (byte) 0x9b, 0, 0, 0, 0, 0, 0, 0, 0};

    /** The IPv4 address an address in 64:ff9b::/96 embeds; any other address as it is. */
    static InetAddress nat64(InetAddress ip) {
        byte[] a = ip.getAddress();
        if (a.length != 16 || !java.util.Arrays.equals(java.util.Arrays.copyOf(a, 12), NAT64_PREFIX)) {
            return ip;
        }
        try {
            return InetAddress.getByAddress(java.util.Arrays.copyOfRange(a, 12, 16));
        } catch (UnknownHostException e) {
            return ip;
        }
    }

    /** An IP literal, never resolving a name; IPv4-mapped IPv6 is its IPv4 address. */
    static InetAddress literal(String h) {
        if (h == null || h.isEmpty()) {
            return null;
        }
        java.util.regex.Matcher m = V4.matcher(h);
        if (m.matches()) {
            for (int i = 1; i <= 4; i++) {
                if (Integer.parseInt(m.group(i)) > 255) {
                    return null;
                }
            }
        } else if (h.indexOf(':') < 0 || !V6.matcher(h).matches()) {
            return null;
        }
        try {
            // A literal: getByName parses it and does not resolve. IPv6 is
            // bracketed so that one that does not parse is refused rather
            // than looked up as a name.
            return InetAddress.getByName(h.indexOf(':') >= 0 ? "[" + h + "]" : h);
        } catch (UnknownHostException e) {
            return null;
        }
    }

    /**
     * The mapping for an environment and the JVM's current properties.
     *
     * @param env     the environment (HTTPS_PROXY, HTTP_PROXY, NO_PROXY, their
     *                lower-case forms, KUBERNETES_SERVICE_HOST)
     * @param current the current value of a system property, or null
     */
    public static Mapping plan(Function<String, String> env, Function<String, String> current) {
        Config config = load(env);
        String noProxy = config.noProxyRaw;
        if (!config.configured() || config.noProxyAll) {
            // No proxy, or NO_PROXY=*: nothing is proxied.
            return new Mapping(config, Optional.empty(), noProxy, Map.of(), false, List.of());
        }
        List<String> warnings = new ArrayList<>();
        String patterns = nonProxyHosts(config, warnings);
        Map<String, String> wanted = new LinkedHashMap<>();
        config.https.ifPresent(p -> {
            wanted.put("https.proxyHost", p.host());
            wanted.put("https.proxyPort", Integer.toString(p.port()));
        });
        config.http.ifPresent(p -> {
            wanted.put("http.proxyHost", p.host());
            wanted.put("http.proxyPort", Integer.toString(p.port()));
        });
        wanted.put("http.nonProxyHosts", patterns);
        boolean explicitProxy = !isEmpty(current.apply("https.proxyHost")) || !isEmpty(current.apply("http.proxyHost"));
        Map<String, String> set = new LinkedHashMap<>();
        for (Map.Entry<String, String> e : wanted.entrySet()) {
            String now = current.apply(e.getKey());
            if (isEmpty(now)) {
                set.put(e.getKey(), e.getValue());
            } else if (!now.equals(e.getValue())) {
                warnings.add("-D" + e.getKey() + "=" + now + " is set explicitly and wins over the value from "
                        + "the environment (" + e.getValue() + ")");
            }
        }
        return new Mapping(config, config.https, noProxy, Collections.unmodifiableMap(set), !explicitProxy,
                List.copyOf(warnings));
    }

    private static boolean isEmpty(String s) {
        return s == null || s.isEmpty();
    }

    /**
     * The rule as {@code http.nonProxyHosts} patterns, for libraries that read
     * that property rather than the default selector: the always-direct
     * patterns, then each NO_PROXY entry the JDK's patterns can say. An entry
     * they cannot say is left out (such a library proxies it) and warned.
     */
    static String nonProxyHosts(Config config, List<String> warnings) {
        Set<String> patterns = new LinkedHashSet<>(ALWAYS_DIRECT);
        if (!config.kubernetesHost.isEmpty()) {
            String k = config.kubernetesHost;
            patterns.add(k.contains(":") ? "[" + k + "]" : k);
        }
        for (Matcher m : config.noProxy) {
            if (m.port() != 0) {
                warnings.add("NO_PROXY entry " + m.entry() + " names a port, which http.nonProxyHosts cannot say;"
                        + " the JVM's proxy selector honours it, a library reading http.nonProxyHosts proxies it");
                continue;
            }
            if (m.network() != null) {
                byte[] b = m.network();
                if (b.length == 16) {
                    if (m.bits() == 128) {
                        try {
                            patterns.add("[" + InetAddress.getByAddress(b).getHostAddress() + "]");
                        } catch (UnknownHostException e) {
                            throw new IllegalStateException(e);
                        }
                    } else {
                        warnings.add("NO_PROXY entry " + m.entry() + " is an IPv6 range, which http.nonProxyHosts"
                                + " cannot say; the JVM's proxy selector honours it, a library reading"
                                + " http.nonProxyHosts proxies it");
                    }
                    continue;
                }
                String a = Integer.toString(b[0] & 0xff), bb = Integer.toString(b[1] & 0xff);
                String c = Integer.toString(b[2] & 0xff), d = Integer.toString(b[3] & 0xff);
                switch (m.bits()) {
                    case 8 -> patterns.add(a + ".*");
                    case 16 -> patterns.add(a + "." + bb + ".*");
                    case 24 -> patterns.add(a + "." + bb + "." + c + ".*");
                    case 32 -> patterns.add(a + "." + bb + "." + c + "." + d);
                    default -> warnings.add("NO_PROXY entry " + m.entry() + " cannot be expressed as"
                            + " http.nonProxyHosts; the JVM's proxy selector honours it, a library reading"
                            + " http.nonProxyHosts proxies it (name the range on octet boundaries)");
                }
                continue;
            }
            String host = m.suffix().substring(1);
            patterns.add("*." + host);
            if (m.matchHost()) {
                patterns.add(host);
            }
        }
        return String.join("|", patterns);
    }

    private static Mapping applied;

    /**
     * Applies the mapping from the process environment to this JVM, once per
     * process: the properties where unset, and {@link RuleSelector} as the
     * default proxy selector unless an explicit {@code -D} proxy wins. Throws
     * {@link IllegalArgumentException} for a variable that is not usable.
     */
    public static synchronized Mapping applyToSystemProperties() {
        if (applied == null) {
            Mapping mapping = plan(System::getenv, System::getProperty);
            mapping.properties().forEach(System::setProperty);
            if (mapping.selector()) {
                ProxySelector.setDefault(new RuleSelector(mapping.config()));
            }
            applied = mapping;
        }
        return applied;
    }

    /**
     * Spark conf entries that carry the mapping to executors, whose
     * environment is the cluster's and not this process's: each proxy
     * without credentials, and NO_PROXY, as executor environment variables.
     * Each is set only when the user has not set it.
     */
    public static Map<String, String> sparkExecutorConf(Mapping mapping, Function<String, String> sparkConf) {
        Map<String, String> out = new LinkedHashMap<>();
        if (!mapping.config().configured()) {
            return out;
        }
        mapping.config().https().ifPresent(p -> putIfUnset(out, sparkConf, "spark.executorEnv.HTTPS_PROXY", p.url()));
        mapping.config().http().ifPresent(p -> putIfUnset(out, sparkConf, "spark.executorEnv.HTTP_PROXY", p.url()));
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
