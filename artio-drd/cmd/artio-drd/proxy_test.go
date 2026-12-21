package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// The verify evidence records the proxy the checks went through, as
// scheme://host:port with any credentials replaced by REDACTED. The health
// endpoints here are on loopback, which is reached directly whatever
// HTTPS_PROXY says.
func TestVerifyEvidenceRecordsTheProxy(t *testing.T) {
	settings, err := proxyenv.FromEnv(func(k string) string {
		if k == "HTTPS_PROXY" {
			return "http://ops:pa55word@proxy.invalid:3128"
		}
		return ""
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(proxyenv.SetProcess(settings))
	active := healthServer(t, "ACTIVE")
	defer active.Close()

	directory := t.TempDir()
	contextPath := filepath.Join(directory, "context.json")
	evidencePath := filepath.Join(directory, "handoff", "evidence.json")
	context := `{"tenant_id":"t","project_id":"p","dataset_id":"d","correlation_id":"c","environment_id":"e",` +
		`"identity_audit_handle":"sha256:x","component_version":"0.1.0","definition_version":"git:abc"}`
	if err := os.WriteFile(contextPath, []byte(context), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := runVerify([]string{"--artio-orchestra-context", contextPath, "--evidence-out", evidencePath,
		"--health-url", active.URL}); code != 0 {
		t.Fatalf("exit %d", code)
	}
	snapshots, _ := filepath.Glob(filepath.Join(directory, "handoff", "*.health.json"))
	if len(snapshots) != 1 {
		t.Fatalf("snapshots %v", snapshots)
	}
	raw, err := os.ReadFile(snapshots[0])
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), `"proxy": "http://REDACTED@proxy.invalid:3128"`) || strings.Contains(string(raw), "pa55word") {
		t.Fatalf("evidence:\n%s", raw)
	}
}

// A malformed proxy stops the daemon before it does anything, naming the
// variable and not repeating the value.
func TestAMalformedProxyRefusesStartup(t *testing.T) {
	if os.Getenv("ARTIO_DRD_TEST_MAIN") == "1" {
		os.Args = []string{"artio-drd", "verify", "--health-url", "http://127.0.0.1:1/health"}
		main()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestAMalformedProxyRefusesStartup$") // nosemgrep: go.lang.security.audit.dangerous-exec-command.dangerous-exec-command -- test code: the test binary re-run as the daemon // #nosec G204 G702
	for _, kv := range os.Environ() {
		name := strings.ToUpper(strings.SplitN(kv, "=", 2)[0])
		if name != "HTTPS_PROXY" && name != "HTTP_PROXY" && name != "NO_PROXY" {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, "ARTIO_DRD_TEST_MAIN=1", "HTTPS_PROXY=http://ops:pa55word@proxy.corp:99999")
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 2 {
		t.Fatalf("exit %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "artio-drd: HTTPS_PROXY is not a valid proxy URL") || strings.Contains(string(out), "pa55word") {
		t.Fatalf("output:\n%s", out)
	}
}
