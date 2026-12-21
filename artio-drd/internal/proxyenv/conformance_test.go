package proxyenv_test

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// The proxy rule against docs/proxy-conformance.json, a copy of
// artio-ingest's (ci/check.sh fails when the copy differs): the test vectors
// every implementation in the estate passes (artio-ingest docs/PROXY.md).

type conformance struct {
	Runtimes map[string]struct {
		ProxySchemes []string `json:"proxy_schemes"`
	} `json:"runtimes"`
	Cases []struct {
		Name            string            `json:"name"`
		Env             map[string]string `json:"env"`
		URL             string            `json:"url"`
		Expect          string            `json:"expect"`
		ExpectByRuntime map[string]string `json:"expect_by_runtime"`
		Record          json.RawMessage   `json:"record"`
		MustNotContain  string            `json:"must_not_contain"`
	} `json:"cases"`
}

// conformanceFile finds docs/proxy-conformance.json above this package.
func conformanceFile(t *testing.T) []byte {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		b, err := os.ReadFile(filepath.Join(dir, "docs", "proxy-conformance.json"))
		if err == nil {
			return b
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatal("docs/proxy-conformance.json not found above the package")
		}
		dir = parent
	}
}

func TestProxyConformance(t *testing.T) {
	var spec conformance
	if err := json.Unmarshal(conformanceFile(t), &spec); err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(proxyenv.Schemes, ","), strings.Join(spec.Runtimes["go"].ProxySchemes, ","); got != want {
		t.Fatalf("this runtime reaches proxies over %s; the spec says go is %s", got, want)
	}
	if len(spec.Cases) == 0 {
		t.Fatal("no cases")
	}
	for _, tc := range spec.Cases {
		t.Run(tc.Name, func(t *testing.T) {
			// Exactly the case's variables: every other one is unset.
			getenv := func(k string) string { return tc.Env[k] }
			want := tc.Expect
			if w, ok := tc.ExpectByRuntime["go"]; ok {
				want = w
			}
			s, err := proxyenv.FromEnv(getenv)
			if err != nil {
				msg := err.Error()
				if tc.MustNotContain != "" && strings.Contains(msg, tc.MustNotContain) {
					t.Fatalf("the refusal echoes the value: %v", err)
				}
				if v, ok := strings.CutPrefix(want, "refused "); ok {
					if !strings.Contains(msg, v) {
						t.Fatalf("refused, but not naming %s: %v", v, err)
					}
					return
				}
				t.Fatalf("refused (%v); want %s", err, want)
			}
			u, err := url.Parse(tc.URL)
			if err != nil {
				t.Fatal(err)
			}
			got := "direct"
			if p := s.ProxyFor(u); p != nil {
				got = "proxy " + p.Scheme + "://" + proxyenv.CanonicalHost(p)
			}
			if got != want {
				t.Fatalf("got %q, want %q", got, want)
			}
			if len(tc.Record) > 0 {
				var rec *string
				if err := json.Unmarshal(tc.Record, &rec); err != nil {
					t.Fatal(err)
				}
				r := s.Record()
				if (rec == nil) != (r == nil) || (rec != nil && *r != *rec) {
					t.Fatalf("record %v, want %s", r, tc.Record)
				}
			}
		})
	}
}
