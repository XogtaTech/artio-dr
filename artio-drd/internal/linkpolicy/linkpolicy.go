// Package linkpolicy is the rule for Artio DR's own links — the Hadoop KMS
// that hands out data encryption keys, and the daemon's admin API: https,
// with the certificate and hostname verified. Plain http is refused, except
// to a loopback address when the operator has opted in for development with
// ARTIO_ALLOW_LOOPBACK_HTTP=1 (or --allow-loopback-http), which is said
// loudly on standard error.
//
// Customer systems (object stores, catalogs, metastores) are not Artio's
// links and are not governed here.
package linkpolicy

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
)

// Env is the environment switch, and Flag the command-line one, that allow
// plain http to a loopback address.
const (
	Env  = "ARTIO_ALLOW_LOOPBACK_HTTP"
	Flag = "allow-loopback-http"
)

var (
	allowedByFlag atomic.Bool
	warned        sync.Map
)

// Allow records that the operator passed --allow-loopback-http.
func Allow() { allowedByFlag.Store(true) }

// Reset clears the flag; for tests.
func Reset() { allowedByFlag.Store(false) }

// LoopbackHTTPAllowed reports whether plain http to a loopback address is
// allowed: by the flag, or by ARTIO_ALLOW_LOOPBACK_HTTP=1 (or true).
func LoopbackHTTPAllowed() bool {
	if allowedByFlag.Load() {
		return true
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv(Env))) {
	case "1", "true", "yes":
		return true
	}
	return false
}

// Flags takes --allow-loopback-http (one dash or two, bare or =true/=false)
// out of args wherever it stands, records it, and returns the rest.
func Flags(args []string) ([]string, error) {
	rest := make([]string, 0, len(args))
	for _, arg := range args {
		name, value, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if !strings.HasPrefix(arg, "-") || name != Flag {
			rest = append(rest, arg)
			continue
		}
		on := true
		if hasValue {
			switch strings.ToLower(value) {
			case "1", "true":
			case "0", "false":
				on = false
			default:
				return nil, fmt.Errorf("--%s=%q is not a boolean", Flag, value)
			}
		}
		if on {
			Allow()
		}
	}
	return rest, nil
}

// IsLoopbackHost reports whether host (a name or an address, without a port)
// is loopback: localhost, 127.0.0.0/8 or ::1. Any other name counts as
// remote; it is not resolved, because what it resolves to can change.
func IsLoopbackHost(host string) bool {
	host = strings.TrimSuffix(strings.Trim(strings.TrimSpace(host), "[]"), ".")
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// CheckURL applies the rule to one of Artio DR's own endpoints. what names it
// in the error, such as "artio.dr.primary.kmsUrl".
func CheckURL(what, raw string) error {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return fmt.Errorf("%s: %w", what, err)
	}
	return CheckParsed(what, parsed)
}

// CheckParsed is CheckURL for a URL already parsed.
func CheckParsed(what string, parsed *url.URL) error {
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return nil
	case "http":
		host := parsed.Hostname()
		if !IsLoopbackHost(host) {
			return fmt.Errorf("%s must use https: %s://%s would carry it in clear across the network "+
				"(plain http is accepted only to a loopback address, for development, with %s=1)",
				what, parsed.Scheme, parsed.Host, Env)
		}
		if !LoopbackHTTPAllowed() {
			return fmt.Errorf("%s must use https; plain http to the loopback address %s is accepted only "+
				"for development, with %s=1 or --%s", what, parsed.Host, Env, Flag)
		}
		warnOnce(what, parsed.Host)
		return nil
	default:
		return fmt.Errorf("%s must be an https URL, not %q", what, parsed.Scheme)
	}
}

func warnOnce(what, host string) {
	if _, loaded := warned.LoadOrStore(what+"|"+host, true); loaded {
		return
	}
	fmt.Fprintf(os.Stderr, "artio-drd: WARNING: %s uses plain http to %s because %s is set — "+
		"development only; never in production\n", what, host, Env)
}

// ErrDowngrade is returned when a redirect would leave https for http.
var ErrDowngrade = errors.New("refusing a redirect from https to plain http")

// NoDowngrade is an http.Client CheckRedirect that refuses any redirect from
// https to http, and otherwise keeps Go's limit of ten redirects.
func NoDowngrade(request *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}
	for _, previous := range via {
		if strings.EqualFold(previous.URL.Scheme, "https") && !strings.EqualFold(request.URL.Scheme, "https") {
			return fmt.Errorf("%w (%s)", ErrDowngrade, request.URL.Redacted())
		}
	}
	return nil
}
