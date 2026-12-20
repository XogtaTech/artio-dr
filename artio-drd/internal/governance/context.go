package governance

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
)

const (
	defaultRetentionClass = "audit-7y"
	defaultClassification = "INTERNAL"
)

// Context is the non-secret execution identity supplied by Artio Orchestra.
type Context struct {
	TenantID            string `json:"tenant_id"`
	ProjectID           string `json:"project_id"`
	DatasetID           string `json:"dataset_id,omitempty"`
	CorrelationID       string `json:"correlation_id"`
	CausationID         string `json:"causation_id,omitempty"`
	TraceID             string `json:"trace_id,omitempty"`
	EnvironmentID       string `json:"environment_id"`
	IdentityAuditHandle string `json:"identity_audit_handle"`
	ComponentVersion    string `json:"component_version"`
	DefinitionVersion   string `json:"definition_version"`
	RetentionClass      string `json:"retention_class,omitempty"`
	Classification      string `json:"classification,omitempty"`
}

func LoadContext(path string) (Context, error) {
	payload, err := os.ReadFile(path) // #nosec G304 -- the path is operator configuration (CLI argument, config file or environment), read with the daemon's own permissions
	if err != nil {
		return Context{}, fmt.Errorf("read Artio Orchestra context: %w", err)
	}
	var context Context
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&context); err != nil {
		return Context{}, fmt.Errorf("parse Artio Orchestra context: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return Context{}, fmt.Errorf("parse Artio Orchestra context: trailing JSON content")
	}
	if err := context.Validate(); err != nil {
		return Context{}, err
	}
	return context, nil
}

func (context *Context) Validate() error {
	required := map[string]string{
		"tenant_id":             context.TenantID,
		"project_id":            context.ProjectID,
		"correlation_id":        context.CorrelationID,
		"environment_id":        context.EnvironmentID,
		"identity_audit_handle": context.IdentityAuditHandle,
		"component_version":     context.ComponentVersion,
		"definition_version":    context.DefinitionVersion,
	}
	for name, value := range required {
		if strings.TrimSpace(value) == "" {
			return fmt.Errorf("the Artio Orchestra context requires %s", name)
		}
	}
	if context.RetentionClass == "" {
		context.RetentionClass = defaultRetentionClass
	}
	if context.Classification == "" {
		context.Classification = defaultClassification
	}
	return nil
}
