package governance

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestWriteBundleEmitsVerifyEvidenceWithoutLineage(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "handoff", "evidence.json")
	context := validContext()
	result := Result{
		CheckedAt: time.Date(2026, 8, 1, 10, 0, 0, 0, time.UTC),
		Healthy:   true, Reason: "all instances healthy; active leader present",
		Checks: []ProbeResult{{
			Endpoint: "http://active:8080/health", StatusCode: 200, Healthy: true,
			Active: true, Response: json.RawMessage(`{"haRole":"ACTIVE"}`),
		}},
	}

	if err := WriteBundle(path, context, "run-1", result); err != nil {
		t.Fatal(err)
	}
	payload, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var bundle map[string]any
	if err := json.Unmarshal(payload, &bundle); err != nil {
		t.Fatal(err)
	}
	if _, exists := bundle["openlineage_events"]; exists {
		t.Fatal("assurance bundle must not contain lineage")
	}
	if _, exists := bundle["dataset_versions"]; exists {
		t.Fatal("assurance bundle must not create dataset versions")
	}
	event := bundle["evidence_events"].([]any)[0].(map[string]any)
	if event["operation_type"] != "VERIFY" || event["status"] != "SUCCEEDED" {
		t.Fatalf("unexpected evidence: %+v", event)
	}

	artifact := bundle["artifacts"].([]any)[0].(map[string]any)
	snapshotPath := strings.TrimPrefix(artifact["uri"].(string), "file://")
	snapshot, err := os.ReadFile(snapshotPath)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(snapshot)
	if artifact["digest_value"] != hex.EncodeToString(digest[:]) {
		t.Fatal("artifact digest does not match health snapshot")
	}
	if !strings.Contains(string(snapshot), `"definition_version": "git:abc123"`) {
		t.Fatal("health snapshot omitted the governed definition version")
	}
}

func TestFailedAssuranceCarriesRetryableError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "evidence.json")
	result := Result{CheckedAt: time.Now().UTC(), Healthy: false, Reason: "unhealthy"}
	if err := WriteBundle(path, validContext(), "run-2", result); err != nil {
		t.Fatal(err)
	}
	payload, _ := os.ReadFile(path)
	var bundle Bundle
	if err := json.Unmarshal(payload, &bundle); err != nil {
		t.Fatal(err)
	}
	event := bundle.EvidenceEvents[0]
	if event.Status != "FAILED" || event.ErrorCode != "ARTIO_DR_ASSURANCE_FAILED" {
		t.Fatalf("unexpected failed evidence: %+v", event)
	}
	if event.Retryable == nil || !*event.Retryable {
		t.Fatal("health assurance failure must be retryable")
	}
}

func TestContextRejectsUnknownOrMissingAuditIdentity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "context.json")
	if err := os.WriteFile(path, []byte(`{"tenant_id":"xogta","token":"secret"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadContext(path); err == nil || !strings.Contains(err.Error(), "unknown field") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewRunIDIsAUUID(t *testing.T) {
	runID, err := NewRunID()
	if err != nil {
		t.Fatal(err)
	}
	if len(runID) != 36 || runID[14] != '4' {
		t.Fatalf("run ID = %q", runID)
	}
}

func validContext() Context {
	return Context{
		TenantID: "xogta", ProjectID: "dr", CorrelationID: "correlation-1",
		EnvironmentID: "onprem-prod", IdentityAuditHandle: "sha256:identity",
		ComponentVersion: "0.1.0", DefinitionVersion: "git:abc123",
	}
}
