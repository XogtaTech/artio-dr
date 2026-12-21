package cloud

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv/proxytest"
)

// withProxy makes every client in the process see HTTP(S)_PROXY pointing at
// a proxy that records what it is asked and refuses it.
func withProxy(t *testing.T) *proxytest.Proxy {
	t.Helper()
	proxy := proxytest.Start(t, "")
	url := "http://ops:pa55word@" + proxy.Addr
	t.Setenv("HTTPS_PROXY", url)
	t.Setenv("HTTP_PROXY", url)
	t.Setenv("NO_PROXY", "")
	settings, err := proxyenv.FromEnv(func(k string) string {
		switch k {
		case "HTTPS_PROXY", "HTTP_PROXY":
			return url
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(proxyenv.SetProcess(settings))
	return proxy
}

func containerCredentials(t *testing.T, fullURI string) error {
	t.Helper()
	for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
		"AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", fullURI)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	_, err := AWSCredentialsFromEnvironment(ctx)
	return err
}

// The ECS/EKS credentials endpoint is on the node: it is reached directly
// whatever HTTPS_PROXY/HTTP_PROXY say, and its token never goes to a proxy.
func TestContainerCredentialsAreNeverAskedThroughAProxy(t *testing.T) {
	proxy := withProxy(t)
	for _, uri := range []string{"http://169.254.170.2/v2/credentials/x", "http://169.254.170.23/v1/credentials"} {
		if err := containerCredentials(t, uri); err == nil {
			t.Fatalf("%s answered in a test", uri)
		}
	}
	if got := proxy.Tunnels(); len(got) != 0 {
		t.Fatalf("the credentials endpoint was asked through the proxy: %+v", got)
	}
	// A FULL_URI off the node is an ordinary destination, and is proxied.
	_ = containerCredentials(t, "http://credentials.example.test/v1")
	if got := proxy.Tunnels(); len(got) != 1 || !strings.Contains(got[0].Target, "credentials.example.test") {
		t.Fatalf("an off-node credentials endpoint did not use the proxy: %+v", got)
	}
}

// The GCE metadata server is always direct; the Google token endpoint is not.
func TestGoogleMetadataIsNeverAskedThroughAProxy(t *testing.T) {
	proxy := withProxy(t)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	src := &GoogleTokenSource{MetadataEndpoint: "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token"}
	if _, err := src.Token(ctx); err == nil {
		t.Fatal("the metadata server answered in a test")
	}
	if got := proxy.Tunnels(); len(got) != 0 {
		t.Fatalf("the metadata server was asked through the proxy: %+v", got)
	}
	// The stores' client keeps it direct too (the GCS metadata token path).
	tr := defaultHTTPClient().Transport.(*http.Transport)
	for _, u := range []string{"http://metadata.google.internal/computeMetadata/v1/", "http://169.254.169.254/latest/api/token"} {
		req, _ := http.NewRequest(http.MethodGet, u, nil)
		if p, err := tr.Proxy(req); err != nil || p != nil {
			t.Errorf("%s would go to %v (%v)", u, p, err)
		}
	}
	req, _ := http.NewRequest(http.MethodGet, "https://storage.googleapis.com/b", nil)
	if p, err := tr.Proxy(req); err != nil || p == nil || p.Host != proxy.Addr {
		t.Errorf("storage.googleapis.com proxy %v (%v)", p, err)
	}
}
