package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestVerifyWritesSuccessfulEvidenceForActivePassiveFleet(t *testing.T) {
	active := healthServer(t, "ACTIVE")
	defer active.Close()
	passive := healthServer(t, "PASSIVE")
	defer passive.Close()

	directory := t.TempDir()
	contextPath := filepath.Join(directory, "context.json")
	evidencePath := filepath.Join(directory, "handoff", "evidence.json")
	context := `{
  "tenant_id":"xogta",
  "project_id":"disaster-recovery",
  "dataset_id":"dr.service",
  "correlation_id":"correlation-1",
  "environment_id":"onprem-prod",
  "identity_audit_handle":"sha256:identity",
  "component_version":"0.1.0",
  "definition_version":"git:abc123"
}`
	if err := os.WriteFile(contextPath, []byte(context), 0o600); err != nil {
		t.Fatal(err)
	}

	exitCode := runVerify([]string{
		"--artio-orchestra-context", contextPath,
		"--evidence-out", evidencePath,
		"--health-url", active.URL,
		"--health-url", passive.URL,
	})

	if exitCode != 0 {
		t.Fatalf("exit code = %d, want 0", exitCode)
	}
	payload, err := os.ReadFile(evidencePath)
	if err != nil {
		t.Fatal(err)
	}
	var bundle map[string]any
	if err := json.Unmarshal(payload, &bundle); err != nil {
		t.Fatal(err)
	}
	if _, exists := bundle["openlineage_events"]; exists {
		t.Fatal("verify command emitted lineage")
	}
}

func TestVerifyReturnsOneAndStillWritesEvidenceWhenLeaderIsMissing(t *testing.T) {
	passive := healthServer(t, "PASSIVE")
	defer passive.Close()

	directory := t.TempDir()
	contextPath := filepath.Join(directory, "context.json")
	evidencePath := filepath.Join(directory, "evidence.json")
	context := `{
  "tenant_id":"xogta",
  "project_id":"disaster-recovery",
  "correlation_id":"correlation-1",
  "environment_id":"onprem-prod",
  "identity_audit_handle":"sha256:identity",
  "component_version":"0.1.0",
  "definition_version":"git:abc123"
}`
	if err := os.WriteFile(contextPath, []byte(context), 0o600); err != nil {
		t.Fatal(err)
	}

	exitCode := runVerify([]string{
		"--artio-orchestra-context", contextPath,
		"--evidence-out", evidencePath,
		"--health-url", passive.URL,
	})

	if exitCode != 1 {
		t.Fatalf("exit code = %d, want 1", exitCode)
	}
	if _, err := os.Stat(evidencePath); err != nil {
		t.Fatalf("failed assurance did not write evidence: %v", err)
	}
}

func healthServer(t *testing.T, role string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(response http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodGet {
			t.Fatalf("method = %s, want GET", request.Method)
		}
		response.Header().Set("Content-Type", "application/json")
		_, _ = response.Write([]byte(`{"haRole":"` + role + // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter -- test only; a fake server in httptest
			`","phase":"LIVE","zkConnected":true}`))
	}))
}

// The health check stands on its own: the execution context and evidence
// bundle are an optional integration, not a precondition for checking a fleet.
func TestVerifyChecksHealthWithoutAnEvidenceBundle(t *testing.T) {
	active := healthServer(t, "ACTIVE")
	defer active.Close()
	passive := healthServer(t, "PASSIVE")
	defer passive.Close()

	if code := runVerify([]string{
		"--health-url", active.URL,
		"--health-url", passive.URL,
	}); code != 0 {
		t.Fatalf("exit code = %d, want 0", code)
	}
}

// An unhealthy fleet still reports through the exit code with no bundle.
func TestVerifyWithoutEvidenceStillFailsOnAMissingLeader(t *testing.T) {
	passive := healthServer(t, "PASSIVE")
	defer passive.Close()

	if code := runVerify([]string{"--health-url", passive.URL}); code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
}

// Writing a bundle needs both a context to stamp and somewhere to put it.
// Supplying one alone is a mistake worth naming rather than half-honouring.
func TestVerifyRejectsContextAndEvidenceGivenSeparately(t *testing.T) {
	active := healthServer(t, "ACTIVE")
	defer active.Close()
	directory := t.TempDir()

	for _, args := range [][]string{
		{"--health-url", active.URL, "--evidence-out", filepath.Join(directory, "e.json")},
		{"--health-url", active.URL, "--artio-orchestra-context", filepath.Join(directory, "c.json")},
	} {
		if code := runVerify(args); code != 2 {
			t.Fatalf("exit code = %d for %v, want 2", code, args)
		}
	}
}

// --health-url is the one thing verify cannot do without.
func TestVerifyRequiresAtLeastOneHealthURL(t *testing.T) {
	if code := runVerify(nil); code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
}
