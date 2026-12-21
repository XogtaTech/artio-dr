package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// adminFlags are the options `readiness check` and `verify` reach a
// daemon's admin API with.
type adminFlags struct {
	tokenFile, caFile, certFile, keyFile *string
}

func addAdminFlags(flags *flag.FlagSet) adminFlags {
	return adminFlags{
		tokenFile: flags.String("token-file", "", "bearer token for the admin API, from an owner-only file "+
			"(default: ARTIO_DR_ADMIN_TOKEN_FILE)"),
		caFile: flags.String("ca-file", "", "CA certificate(s) the admin API's certificate must chain to "+
			"(default: the system roots)"),
		certFile: flags.String("cert-file", "", "client certificate, for an admin API that requires mutual TLS"),
		keyFile:  flags.String("key-file", "", "the client certificate's private key"),
	}
}

// client builds the HTTP client for the admin API at urls, refusing plain
// http to any of them off loopback.
func (a adminFlags) client(urls []string) (*http.Client, error) {
	for _, raw := range urls {
		if err := adminURLAllowed(raw); err != nil {
			return nil, err
		}
	}
	tokenFile := *a.tokenFile
	if tokenFile == "" {
		tokenFile = strings.TrimSpace(os.Getenv("ARTIO_DR_ADMIN_TOKEN_FILE"))
	}
	return adminClient(tokenFile, *a.caFile, *a.certFile, *a.keyFile)
}

// bearer adds the admin token to every request.
type bearer struct {
	token []byte
	next  http.RoundTripper
}

func (b bearer) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.Header.Set("Authorization", "Bearer "+string(b.token))
	return b.next.RoundTrip(request)
}

// adminClient builds the HTTP client the admin API is reached with: the
// system roots or caFile, a client certificate for mutual TLS, and the bearer
// token from tokenFile. It follows no redirect, so the token goes nowhere but
// the URL given.
func adminClient(tokenFile, caFile, certFile, keyFile string) (*http.Client, error) {
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pem, err := os.ReadFile(caFile) // #nosec G304 -- the operator's CA file from the command line
		if err != nil {
			return nil, fmt.Errorf("--ca-file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("--ca-file %s holds no PEM certificate", caFile)
		}
		tlsConfig.RootCAs = pool
	}
	if (certFile == "") != (keyFile == "") {
		return nil, errors.New("--cert-file and --key-file go together")
	}
	if certFile != "" {
		certificate, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("client certificate: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{certificate}
	}
	var token []byte
	if tokenFile != "" {
		var err error
		if token, err = secretenv.ReadFile(tokenFile); err != nil {
			return nil, fmt.Errorf("admin token: %w", err)
		}
		if len(token) == 0 {
			return nil, fmt.Errorf("admin token file %s is empty", tokenFile)
		}
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsConfig
	transport.Proxy = proxyenv.Proxy
	var roundTripper http.RoundTripper = transport
	if len(token) > 0 {
		roundTripper = bearer{token: token, next: transport}
	}
	return &http.Client{Timeout: 20 * time.Second, Transport: roundTripper,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}, nil
}

// adminURLAllowed refuses plain http to an admin API that is not on
// loopback: off loopback the daemon serves https only, and a token sent in
// clear would be anyone's.
func adminURLAllowed(raw string) error {
	parsed, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("--readiness-url %s: %w", raw, err)
	}
	switch parsed.Scheme {
	case "https":
		return nil
	case "http":
		if linkpolicy.IsLoopbackHost(parsed.Hostname()) {
			return nil
		}
		return fmt.Errorf("--readiness-url %s: a daemon's admin API off loopback is served over https only", raw)
	default:
		return fmt.Errorf("--readiness-url %s: want an http(s) URL", raw)
	}
}
