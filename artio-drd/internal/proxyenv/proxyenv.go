// Package proxyenv is where every HTTP client in this module takes its proxy
// from: HTTPS_PROXY, HTTP_PROXY and NO_PROXY (or their lower-case forms),
// read once per process.
//
// The rule is artio-ingest's docs/PROXY.md, and docs/proxy-conformance.json
// (a copy of artio-ingest's, diff-checked by ci/check.sh) is its test
// vectors, which this package passes. In short:
//
//   - https and wss destinations use HTTPS_PROXY, http and ws HTTP_PROXY;
//     HTTP_PROXY never carries an https destination. ALL_PROXY is not read.
//     An empty upper-case spelling falls back to the lower-case one; both set
//     and different is refused, because tools disagree on which wins.
//   - A proxy URL is http, https, socks5 or socks5h; a bare host:port is
//     http; a missing port is the scheme's default (80, 443, 1080).
//   - NO_PROXY entries: * (everything), a name (itself and its subdomains),
//     .name or *.name (subdomains only), an IP address, a CIDR, and a name
//     or address with :port, the port honoured. A name never matches an
//     IP-literal destination. A malformed entry is refused, even when no
//     proxy is set.
//   - Always direct, whatever the variables say, because they are host-local
//     by definition (a proxy cannot reach them, and the credentials sent to
//     them must not travel through one): loopback (localhost, *.localhost,
//     127.0.0.0/8, ::1), link-local addresses (169.254.0.0/16, fe80::/10,
//     where cloud instance metadata lives) with the metadata names
//     metadata.google.internal, fd00:ec2::254 and fd00:ec2::23, and the
//     in-cluster Kubernetes API (KUBERNETES_SERVICE_HOST, kubernetes.default,
//     kubernetes.default.svc and the names under it). An address counts
//     however it is written: inet_aton's forms (2852039166, 0xa9fea9fe,
//     0251.0376.0251.0376, 169.254.43518) and the NAT64 prefix 64:ff9b::/96.
//
// A variable that is not usable is refused, naming the variable and never
// echoing the value (it may carry the proxy's password). A proxy in use is
// said once per process, loudly, and recorded in the run's evidence (Record),
// its credentials redacted in both.
//
// TLS is unchanged by a proxy. An https destination is reached through an
// HTTP CONNECT tunnel and the handshake is end to end with the destination,
// verified against the destination's name and the client's own roots; the
// proxy carries bytes it cannot read. What a proxy does decide is which
// address each connection reaches, which is why its use is never silent.
package proxyenv

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
)

// AlwaysDirectHosts names, for messages and docs, what is never proxied.
const AlwaysDirectHosts = "loopback, link-local and cloud metadata (169.254.0.0/16, fe80::/10, " +
	"metadata.google.internal, fd00:ec2::254, fd00:ec2::23), the in-cluster Kubernetes API"

// Schemes are the proxy URL schemes this runtime reaches a proxy over: Go's
// transport speaks HTTP CONNECT in clear or over TLS, and SOCKS5.
var Schemes = []string{"http", "https", "socks5", "socks5h"}

// defaultPorts are the ports a destination or proxy URL without one means.
var defaultPorts = map[string]string{
	"http": "80", "ws": "80", "https": "443", "wss": "443", "socks5": "1080", "socks5h": "1080",
}

// Settings is one reading of the proxy variables.
type Settings struct {
	httpsName, httpName string // the variable each value came from
	https, http         *url.URL
	noProxy             string
	kubernetesHost      string
	bypass              []matcher
	bypassAll           bool
}

// FromEnv reads the variables through getenv. Each is read upper case
// first; an empty (or blank) value is unset; both spellings set to
// different values is refused.
func FromEnv(getenv func(string) string) (*Settings, error) {
	s := &Settings{kubernetesHost: normalHost(strings.TrimSpace(getenv("KUBERNETES_SERVICE_HOST")))}
	var err error
	if s.httpsName, s.https, err = proxyVar(getenv, "HTTPS_PROXY"); err != nil {
		return nil, err
	}
	if s.httpName, s.http, err = proxyVar(getenv, "HTTP_PROXY"); err != nil {
		return nil, err
	}
	name, raw, err := pick(getenv, "NO_PROXY")
	if err != nil {
		return nil, err
	}
	s.noProxy = raw
	if err := s.parseNoProxy(name, raw); err != nil {
		return nil, err
	}
	return s, nil
}

// pick reads one variable, the upper-case spelling first; an empty one is
// unset. Both spellings set to different values is refused: tools disagree
// on which wins, so neither is guessed.
func pick(getenv func(string) string, upper string) (name, value string, err error) {
	lower := strings.ToLower(upper)
	u := strings.TrimSpace(getenv(upper))
	l := strings.TrimSpace(getenv(lower))
	switch {
	case u != "" && l != "" && u != l:
		return upper, "", fmt.Errorf("%s and %s are both set and differ; set one of them, or both to the same value",
			upper, lower)
	case u != "":
		return upper, u, nil
	case l != "":
		return lower, l, nil
	}
	return upper, "", nil
}

func proxyVar(getenv func(string) string, upper string) (string, *url.URL, error) {
	name, raw, err := pick(getenv, upper)
	if err != nil || raw == "" {
		return name, nil, err
	}
	u, reason := parseProxyURL(raw)
	if reason != "" {
		return name, nil, fmt.Errorf("%s is not a valid proxy URL (%s); set it to http://host:port "+
			"(with credentials, http://user:password@host:port) or unset it", name, reason)
	}
	return name, u, nil
}

// parseProxyURL checks one proxy value. The value itself is never quoted
// back: it may carry the proxy's password.
func parseProxyURL(raw string) (*url.URL, string) {
	if strings.ContainsAny(raw, " \t\r\n") {
		return nil, "it contains white space"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		if strings.Contains(raw, "://") {
			return nil, "it does not parse as a URL"
		}
		// A bare host:port is http://host:port, as Go and curl read it.
		if u, err = url.Parse("http://" + raw); err != nil {
			return nil, "it does not parse as a URL"
		}
	}
	u.Scheme = strings.ToLower(u.Scheme)
	supported := false
	for _, s := range Schemes {
		supported = supported || u.Scheme == s
	}
	if !supported {
		return nil, "scheme " + strconv.Quote(u.Scheme) + " is not one this client reaches a proxy over (" +
			strings.Join(Schemes, ", ") + ")"
	}
	if u.Hostname() == "" {
		return nil, "it names no host"
	}
	if p := u.Port(); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 1 || n > 65535 {
			return nil, "the port is not a number from 1 to 65535"
		}
	} else if strings.HasSuffix(u.Host, ":") {
		return nil, "the port is empty"
	}
	if u.Path != "" && u.Path != "/" {
		return nil, "a proxy URL has no path"
	}
	if u.RawQuery != "" || u.Fragment != "" || u.ForceQuery || strings.Contains(raw, "#") || u.Opaque != "" {
		return nil, "a proxy URL has no query or fragment"
	}
	u.Host = strings.ToLower(u.Host)
	return u, ""
}

// matcher is one NO_PROXY entry: a CIDR, or an IP address, matches
// addresses; a name matches itself and its subdomains, a leading "." (or
// "*.") only its subdomains. A name never matches an address. An address or
// name with :port matches only that port.
type matcher struct {
	ipnet     *net.IPNet
	ip        net.IP
	suffix    string
	matchHost bool
	port      string
}

func (m matcher) match(host, port string, ip net.IP) bool {
	if m.port != "" && m.port != port {
		return false
	}
	switch {
	case m.ipnet != nil:
		return ip != nil && m.ipnet.Contains(ip)
	case m.ip != nil:
		return ip != nil && m.ip.Equal(ip)
	case ip != nil:
		return false
	}
	return strings.HasSuffix(host, m.suffix) || (m.matchHost && host == m.suffix[1:])
}

func (s *Settings) parseNoProxy(name, raw string) error {
	if raw == "" {
		return nil
	}
	entries := strings.Split(raw, ",")
	for i, p := range entries {
		p = strings.ToLower(strings.TrimSpace(p))
		if p == "" {
			continue
		}
		if p == "*" {
			s.bypassAll = true
			continue
		}
		m, reason := parseNoProxyEntry(p)
		if reason != "" {
			return fmt.Errorf("%s entry %d of %d is not usable (%s); an entry is *, a name, .name, *.name, "+
				"an IP address or a CIDR, a name or address optionally with :port; fix or remove it",
				name, i+1, len(entries), reason)
		}
		s.bypass = append(s.bypass, m)
	}
	return nil
}

func parseNoProxyEntry(p string) (matcher, string) {
	if strings.ContainsAny(p, " \t\r\n/@?#") && !isCIDR(p) {
		if strings.Contains(p, "/") {
			return matcher{}, "a / that is not a CIDR (an entry is not a URL or a path)"
		}
		return matcher{}, "white space or a character a host name does not have"
	}
	if strings.Contains(p, "/") {
		_, n, err := net.ParseCIDR(p)
		if err != nil {
			return matcher{}, "not a CIDR"
		}
		return matcher{ipnet: n}, ""
	}
	if ip := net.ParseIP(p); ip != nil {
		return matcher{ip: ip}, ""
	}
	host, port := p, ""
	if strings.HasPrefix(p, "[") {
		if h, pt, err := net.SplitHostPort(p); err == nil {
			host, port = h, pt
		} else if strings.HasSuffix(p, "]") {
			host = p[1 : len(p)-1]
		} else {
			return matcher{}, "an unclosed ["
		}
		ip := net.ParseIP(host)
		if ip == nil {
			return matcher{}, "brackets around something that is not an IPv6 address"
		}
		if port != "" {
			var reason string
			if port, reason = entryPort(port); reason != "" {
				return matcher{}, reason
			}
		}
		return matcher{ip: ip, port: port}, ""
	}
	if i := strings.LastIndexByte(p, ':'); i >= 0 {
		var reason string
		host = p[:i]
		if port, reason = entryPort(p[i+1:]); reason != "" {
			return matcher{}, reason
		}
	}
	if ip := net.ParseIP(host); ip != nil {
		return matcher{ip: ip, port: port}, ""
	}
	host = strings.TrimSuffix(host, ".")
	m := matcher{port: port, matchHost: true}
	switch {
	case strings.HasPrefix(host, "*."):
		host, m.matchHost = host[2:], false
	case strings.HasPrefix(host, "."):
		host, m.matchHost = host[1:], false
	}
	if reason := nameReason(host); reason != "" {
		return matcher{}, reason
	}
	m.suffix = "." + host
	return m, ""
}

func isCIDR(p string) bool {
	_, _, err := net.ParseCIDR(p)
	return err == nil
}

// entryPort validates a NO_PROXY port and returns it without leading zeros,
// as a destination's port is compared.
func entryPort(s string) (string, string) {
	if s == "" {
		return "", "an empty port"
	}
	for _, r := range s {
		if r < '0' || r > '9' {
			return "", "a port that is not a number"
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil || n < 1 || n > 65535 {
		return "", "a port outside 1 to 65535"
	}
	return strconv.Itoa(n), ""
}

// nameReason says why name is not a host name NO_PROXY can match, or "".
func nameReason(name string) string {
	if name == "" {
		return "no host"
	}
	labels := strings.Split(name, ".")
	for _, l := range labels {
		if l == "" {
			return "an empty label"
		}
		for _, r := range l {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '-' && r != '_' {
				if r == '*' {
					return "a * that is not a leading *."
				}
				return "a character a host name does not have"
			}
		}
	}
	if last := labels[len(labels)-1]; strings.Trim(last, "0123456789") == "" {
		return "a partial IP address (use a CIDR)"
	}
	return ""
}

// Configured reports whether any proxy variable is set.
func (s *Settings) Configured() bool {
	return s != nil && (s.https != nil || s.http != nil)
}

// Proxy is an http.Transport's Proxy function: nil for a direct connection.
func (s *Settings) Proxy(req *http.Request) (*url.URL, error) {
	if s == nil || req == nil {
		return nil, nil
	}
	return s.ProxyFor(req.URL), nil
}

// ProxyFor is the proxy a request to u goes through, or nil for direct.
func (s *Settings) ProxyFor(u *url.URL) *url.URL {
	if s == nil || u == nil {
		return nil
	}
	var p *url.URL
	switch strings.ToLower(u.Scheme) {
	case "https", "wss":
		p = s.https
	case "http", "ws":
		p = s.http
	}
	if p == nil {
		return nil
	}
	host := normalHost(u.Hostname())
	if s.AlwaysDirect(host) || s.bypassed(host, portOf(u)) {
		return nil
	}
	return p
}

func (s *Settings) bypassed(host, port string) bool {
	if s.bypassAll {
		return true
	}
	ip := parseIP(host)
	for _, m := range s.bypass {
		if m.match(host, port, ip) {
			return true
		}
	}
	return false
}

var metadataIPs = []net.IP{net.ParseIP("fd00:ec2::254"), net.ParseIP("fd00:ec2::23")}

// AlwaysDirect reports whether host is one no proxy is ever used for.
func (s *Settings) AlwaysDirect(host string) bool {
	h := normalHost(host)
	switch h {
	case "", "localhost", "metadata.google.internal", "kubernetes.default", "kubernetes.default.svc":
		return true
	}
	if strings.HasSuffix(h, ".localhost") || strings.HasPrefix(h, "kubernetes.default.svc.") {
		return true
	}
	ip := parseIP(h)
	if s != nil && s.kubernetesHost != "" {
		if h == s.kubernetesHost {
			return true
		}
		if k := parseIP(s.kubernetesHost); k != nil && ip != nil && k.Equal(ip) {
			return true
		}
	}
	if ip == nil {
		// 2852039166, 0xa9fea9fe, 0251.0376.0251.0376, 169.254.43518: not
		// an address to the URL parser, but one to a resolver that reads
		// the host as inet_aton does.
		ip = inetAton(h)
	}
	if ip == nil {
		return false
	}
	if v4 := nat64(ip); v4 != nil {
		ip = v4
	}
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() {
		return true
	}
	for _, m := range metadataIPs {
		if ip.Equal(m) {
			return true
		}
	}
	return false
}

// nat64Prefix is the NAT64 well-known prefix, 64:ff9b::/96.
var nat64Prefix = net.ParseIP("64:ff9b::")

// nat64 is the IPv4 address an address in 64:ff9b::/96 embeds, or nil.
func nat64(ip net.IP) net.IP {
	if ip.To4() != nil || len(ip) != net.IPv6len || !ip[:12].Equal(nat64Prefix[:12]) {
		return nil
	}
	return net.IPv4(ip[12], ip[13], ip[14], ip[15])
}

// inetAton reads host as inet_aton does: one to four parts, each decimal,
// 0x hex or 0-led octal, the last filling the remaining bytes. It returns nil
// for anything else (a name).
func inetAton(host string) net.IP {
	parts := strings.Split(host, ".")
	if len(parts) > 4 {
		return nil
	}
	vals := make([]uint64, len(parts))
	for i, p := range parts {
		base, digits := 10, p
		switch {
		case len(p) > 2 && (p[:2] == "0x" || p[:2] == "0X"):
			base, digits = 16, p[2:]
		case len(p) > 1 && p[0] == '0':
			base, digits = 8, p[1:]
		}
		if digits == "" {
			return nil
		}
		v, err := strconv.ParseUint(digits, base, 32)
		if err != nil {
			return nil
		}
		vals[i] = v
	}
	var n uint64
	for i, v := range vals[:len(vals)-1] {
		if v > 0xff {
			return nil
		}
		n |= v << (8 * (3 - i))
	}
	last := vals[len(vals)-1]
	if last >= 1<<(8*(5-len(vals))) {
		return nil
	}
	n |= last
	// Through the dotted text: no narrowing conversion of n.
	return net.ParseIP(fmt.Sprintf("%d.%d.%d.%d", n>>24, n>>16&0xff, n>>8&0xff, n&0xff))
}

func normalHost(h string) string {
	h = strings.ToLower(strings.TrimSpace(h))
	h = strings.TrimSuffix(strings.TrimPrefix(h, "["), "]")
	return strings.TrimSuffix(h, ".")
}

// parseIP parses an address, with any IPv6 zone (fe80::1%eth0) dropped.
func parseIP(host string) net.IP {
	if i := strings.IndexByte(host, '%'); i >= 0 {
		host = host[:i]
	}
	return net.ParseIP(host)
}

func portOf(u *url.URL) string {
	if p := u.Port(); p != "" {
		if n, err := strconv.Atoi(p); err == nil {
			return strconv.Itoa(n)
		}
		return p
	}
	return defaultPorts[strings.ToLower(u.Scheme)]
}

// CanonicalHost is a proxy's host:port with the scheme's default port
// written when the URL has none.
func CanonicalHost(u *url.URL) string {
	port := u.Port()
	if port == "" {
		port = defaultPorts[u.Scheme]
	}
	return net.JoinHostPort(u.Hostname(), port)
}

// Redacted is a proxy URL fit for a log line or a record: scheme, host and
// port (the default written), any credentials replaced by REDACTED.
func Redacted(u *url.URL) string {
	if u == nil {
		return ""
	}
	s := u.Scheme + "://"
	if u.User != nil {
		s += "REDACTED@"
	}
	return s + CanonicalHost(u)
}

// Record is what a run's evidence carries: the proxy redacted (both, as
// "https:<a> http:<b>", when HTTPS_PROXY and HTTP_PROXY differ), or nil
// when there is none.
func (s *Settings) Record() *string {
	if !s.Configured() {
		return nil
	}
	var r string
	switch {
	case s.http == nil:
		r = Redacted(s.https)
	case s.https == nil:
		r = Redacted(s.http)
	default:
		hs, h := Redacted(s.https), Redacted(s.http)
		r = hs
		if hs != h {
			r = "https:" + hs + " http:" + h
		}
	}
	return &r
}

// Warning is the once-per-process statement of a proxy in use, or "" when
// none is configured.
func (s *Settings) Warning() string {
	if !s.Configured() {
		return ""
	}
	var via []string
	if s.https != nil {
		via = append(via, fmt.Sprintf("https:// through %s (%s)", Redacted(s.https), s.httpsName))
	}
	if s.http != nil {
		via = append(via, fmt.Sprintf("http:// through %s (%s)", Redacted(s.http), s.httpName))
	}
	noProxy := s.noProxy
	if noProxy == "" {
		noProxy = "(unset)"
	}
	return "WARNING: outbound HTTP goes through a proxy: " + strings.Join(via, "; ") +
		"; NO_PROXY=" + noProxy + ". The proxy chooses the address each proxied connection reaches; " +
		"TLS is still end to end and verified against the destination's name, never the proxy's. " +
		"Always direct: " + AlwaysDirectHosts + "."
}

var (
	processMu       sync.Mutex
	processLoaded   bool
	processSettings *Settings
	processErr      error
	warnOnce        sync.Once
)

// Process is this process's reading of the environment, made once.
func Process() (*Settings, error) {
	processMu.Lock()
	defer processMu.Unlock()
	if !processLoaded {
		processSettings, processErr = FromEnv(os.Getenv)
		processLoaded = true
	}
	return processSettings, processErr
}

// SetProcess replaces the process's settings and returns what restores the
// previous ones. For tests, which cannot change the environment once it has
// been read.
func SetProcess(s *Settings) (restore func()) {
	processMu.Lock()
	defer processMu.Unlock()
	loaded, settings, err := processLoaded, processSettings, processErr
	processLoaded, processSettings, processErr = true, s, nil
	return func() {
		processMu.Lock()
		defer processMu.Unlock()
		processLoaded, processSettings, processErr = loaded, settings, err
	}
}

// Proxy is the process-wide Proxy function every hand-built http.Transport
// in this module sets. A malformed proxy variable fails the request, naming
// the variable; Startup refuses it before any request is made.
func Proxy(req *http.Request) (*url.URL, error) {
	s, err := Process()
	if err != nil {
		return nil, err
	}
	return s.Proxy(req)
}

// Record is the process's proxy for a run's evidence; nil when there is none
// or the variables did not parse (Startup refuses that).
func Record() *string {
	s, err := Process()
	if err != nil {
		return nil
	}
	return s.Record()
}

// Transport is http.DefaultTransport's settings with this package's Proxy.
func Transport() *http.Transport {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.Proxy = Proxy
	return tr
}

// Startup reads the variables, refuses malformed ones, writes the warning to
// w once per process when a proxy is configured, and makes Proxy the
// default transport's, so a library client built on http.DefaultTransport or
// http.DefaultClient follows the same rules. Call it first thing in main.
func Startup(w io.Writer) (*Settings, error) {
	s, err := Process()
	if err != nil {
		return nil, err
	}
	if dt, ok := http.DefaultTransport.(*http.Transport); ok {
		dt.Proxy = Proxy
	}
	warnOnce.Do(func() {
		if msg := s.Warning(); msg != "" {
			fmt.Fprintln(w, msg)
		}
	})
	return s, nil
}
