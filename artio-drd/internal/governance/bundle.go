package governance

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

const BundleSchemaVersion = "1.1.0"

type Artifact struct {
	ArtifactID      string `json:"artifact_id"`
	TenantID        string `json:"tenant_id"`
	Kind            string `json:"kind"`
	URI             string `json:"uri"`
	MediaType       string `json:"media_type"`
	DigestAlgorithm string `json:"digest_algorithm"`
	DigestValue     string `json:"digest_value"`
	ProducerRunID   string `json:"producer_run_id"`
	RetentionClass  string `json:"retention_class"`
	CreatedAt       string `json:"created_at"`
	SizeBytes       int    `json:"size_bytes"`
	Classification  string `json:"classification"`
}

type EvidenceEvent struct {
	EventID                   string   `json:"event_id"`
	TenantID                  string   `json:"tenant_id"`
	CorrelationID             string   `json:"correlation_id"`
	CausationID               string   `json:"causation_id,omitempty"`
	TraceID                   string   `json:"trace_id,omitempty"`
	ComponentName             string   `json:"component_name"`
	ComponentVersion          string   `json:"component_version"`
	NativeRunID               string   `json:"native_run_id"`
	EnvironmentID             string   `json:"environment_id"`
	IdentityAuditHandle       string   `json:"identity_audit_handle"`
	OperationType             string   `json:"operation_type"`
	Status                    string   `json:"status"`
	InputArtifactIDs          []string `json:"input_artifact_ids"`
	OutputArtifactIDs         []string `json:"output_artifact_ids"`
	ConsumedDatasetVersionIDs []string `json:"consumed_dataset_version_ids"`
	ProducedDatasetVersionIDs []string `json:"produced_dataset_version_ids"`
	NativeManifestArtifactID  string   `json:"native_manifest_artifact_id"`
	ErrorCode                 string   `json:"error_code,omitempty"`
	ErrorCategory             string   `json:"error_category,omitempty"`
	Retryable                 *bool    `json:"retryable,omitempty"`
	OccurredAt                string   `json:"occurred_at"`
}

type Bundle struct {
	SchemaVersion  string          `json:"schema_version"`
	ProjectID      string          `json:"project_id"`
	DatasetID      string          `json:"dataset_id,omitempty"`
	NativeRunID    string          `json:"native_run_id"`
	Artifacts      []Artifact      `json:"artifacts"`
	EvidenceEvents []EvidenceEvent `json:"evidence_events"`
}

func WriteBundle(path string, context Context, runID string, result Result) error {
	if err := context.Validate(); err != nil {
		return err
	}
	if runID == "" {
		return fmt.Errorf("native run ID is required")
	}
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return err
	}

	snapshotPath := filepath.Join(directory, runID+".health.json")
	snapshot := struct {
		SchemaVersion     string `json:"schema_version"`
		NativeRunID       string `json:"native_run_id"`
		DefinitionVersion string `json:"definition_version"`
		Result
	}{
		SchemaVersion: "1.0.0", NativeRunID: runID,
		DefinitionVersion: context.DefinitionVersion, Result: result,
	}
	snapshotPayload, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return err
	}
	snapshotPayload = append(snapshotPayload, '\n')
	if err := os.WriteFile(snapshotPath, snapshotPayload, 0o640); err != nil { // #nosec G306 -- run evidence, group-readable on purpose so the orchestration agent that collects it can; it holds no secret
		return err
	}
	absoluteSnapshot, err := filepath.Abs(snapshotPath)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(snapshotPayload)
	artifactID := runID + ":health-snapshot"
	artifact := Artifact{
		ArtifactID: artifactID, TenantID: context.TenantID, Kind: "health_snapshot",
		URI:             (&url.URL{Scheme: "file", Path: filepath.ToSlash(absoluteSnapshot)}).String(),
		MediaType:       "application/json",
		DigestAlgorithm: "SHA256", DigestValue: hex.EncodeToString(digest[:]),
		ProducerRunID: runID, RetentionClass: context.RetentionClass,
		CreatedAt: result.CheckedAt.Format(time.RFC3339Nano), SizeBytes: len(snapshotPayload),
		Classification: context.Classification,
	}
	event := EvidenceEvent{
		EventID: runID + ":verify", TenantID: context.TenantID,
		CorrelationID: context.CorrelationID, CausationID: context.CausationID,
		TraceID: context.TraceID, ComponentName: "artio-drd",
		ComponentVersion: context.ComponentVersion, NativeRunID: runID,
		EnvironmentID: context.EnvironmentID, IdentityAuditHandle: context.IdentityAuditHandle,
		OperationType: "VERIFY", Status: "SUCCEEDED",
		InputArtifactIDs: []string{}, OutputArtifactIDs: []string{artifactID},
		ConsumedDatasetVersionIDs: []string{}, ProducedDatasetVersionIDs: []string{},
		NativeManifestArtifactID: artifactID,
		OccurredAt:               result.CheckedAt.Format(time.RFC3339Nano),
	}
	if !result.Healthy {
		retryable := true
		event.Status = "FAILED"
		event.ErrorCode = "ARTIO_DR_ASSURANCE_FAILED"
		event.ErrorCategory = "HEALTH"
		event.Retryable = &retryable
	}
	bundle := Bundle{
		SchemaVersion: BundleSchemaVersion, ProjectID: context.ProjectID,
		DatasetID: context.DatasetID, NativeRunID: runID, Artifacts: []Artifact{artifact},
		EvidenceEvents: []EvidenceEvent{event},
	}
	payload, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(payload, '\n'), 0o640) // #nosec G306 -- run evidence, group-readable on purpose so the orchestration agent that collects it can; it holds no secret
}

func NewRunID() (string, error) {
	raw := make([]byte, 16)
	if _, err := rand.Read(raw); err != nil {
		return "", err
	}
	raw[6] = (raw[6] & 0x0f) | 0x40
	raw[8] = (raw[8] & 0x3f) | 0x80
	return fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		raw[0:4], raw[4:6], raw[6:8], raw[8:10], raw[10:16]), nil
}
