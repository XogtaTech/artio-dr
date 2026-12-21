package admin

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"
)

var live = staticProvider{health: Health{HARole: "ACTIVE", Phase: "LIVE", ZKConnected: true}}

// Off loopback, the admin API is refused unless it is TLS with client
// authentication: a bearer token or client certificates.
func TestAdminRefusesToListenOffLoopbackWithoutTLSAndAuthentication(t *testing.T) {
	ca := newCA(t)
	serverTLS := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{ca.issue(t, "server", true)}}
	for name, options := range map[string]Options{
		"nothing":                    {},
		"token without TLS":          {Token: []byte("t")},
		"TLS without a client check": {TLS: serverTLS},
	} {
		if server, err := StartWithOptions("0.0.0.0:0", live, nil, options); err == nil {
			_ = server.Close()
			t.Errorf("%s: listened off loopback", name)
		} else if !strings.Contains(err.Error(), "refusing to serve the admin API") {
			t.Errorf("%s: %v", name, err)
		}
	}
	for _, address := range []string{"127.0.0.1:0", "localhost:0", "[::1]:0"} {
		server, err := StartWithOptions(address, live, nil, Options{})
		if err != nil {
			if strings.Contains(address, "::1") && strings.Contains(err.Error(), "address") {
				continue // no IPv6 loopback on this host
			}
			t.Errorf("%s: %v", address, err)
			continue
		}
		_ = server.Close()
	}
}

type fixedMetrics string

func (m fixedMetrics) Write(body *strings.Builder) { body.WriteString(string(m)) }

// The Prometheus endpoint is served by the admin listener, so it is under the
// same rule: with a token set, a scrape must present it too.
func TestAdminTokenIsRequiredOnEveryEndpoint(t *testing.T) {
	server, err := StartWithOptions("127.0.0.1:0", live, fixedMetrics("artio_dr_up 1\n"), Options{Token: []byte("tok-1")})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	for _, path := range []string{"/health", "/admin/watermark", "/metrics"} {
		for header, want := range map[string]int{"": 401, "Bearer wrong": 401, "Bearer tok-1": 200, "tok-1": 401} {
			request, _ := http.NewRequest(http.MethodGet, server.URL()+path, nil)
			if header != "" {
				request.Header.Set("Authorization", header)
			}
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatal(err)
			}
			_ = response.Body.Close()
			if response.StatusCode != want {
				t.Errorf("%s with %q: %d, want %d", path, header, response.StatusCode, want)
			}
		}
	}
}

func TestAdminMutualTLSRefusesAClientWithoutACertificate(t *testing.T) {
	ca := newCA(t)
	serverTLS := &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{ca.issue(t, "server", true)},
		ClientCAs: ca.pool, ClientAuth: tls.RequireAndVerifyClientCert}
	server, err := StartWithOptions("127.0.0.1:0", live, nil, Options{TLS: serverTLS})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	if !strings.HasPrefix(server.URL(), "https://") {
		t.Fatalf("URL = %s", server.URL())
	}
	anonymous := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: ca.pool}}}
	if response, err := anonymous.Get(server.URL() + "/health"); err == nil {
		_ = response.Body.Close()
		t.Fatal("a client without a certificate was served")
	}
	client := &http.Client{Transport: &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: ca.pool,
		Certificates: []tls.Certificate{ca.issue(t, "operator", false)}}}}
	response, err := client.Get(server.URL() + "/health")
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status %d", response.StatusCode)
	}
}

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newCA(t *testing.T) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		KeyUsage: x509.KeyUsageCertSign, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, _ := x509.ParseCertificate(der)
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return testCA{cert: cert, key: key, pool: pool}
}

func (ca testCA) issue(t *testing.T, name string, server bool) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: name},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	if server {
		template.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		template.IPAddresses = []net.IP{net.ParseIP("127.0.0.1")}
		template.DNSNames = []string{"localhost"}
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
