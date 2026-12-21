package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// GlueCatalog reads Iceberg tables from the AWS Glue Data Catalog through
// its JSON API: a table's metadata location is the parameter
// metadata_location Glue keeps for an Iceberg table. Read-only here; the
// source side of a replication.
type GlueCatalog struct {
	Region      string
	Credentials cloud.AWSCredentials
	Endpoint    string
	HTTP        *http.Client
}

func (g *GlueCatalog) call(ctx context.Context, target string, body any, out any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	endpoint := g.Endpoint
	if endpoint == "" {
		endpoint = "https://glue." + g.Region + ".amazonaws.com/"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "AWSGlue."+target)
	cloud.SignV4(req, raw, g.Region, "glue", g.Credentials)
	client := g.HTTP
	if client == nil {
		client = &http.Client{Timeout: time.Minute, Transport: proxyenv.Transport()}
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("glue: %s: %w", target, err)
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(payload))
		if len(msg) > 300 {
			msg = msg[:300]
		}
		if resp.StatusCode == http.StatusBadRequest && strings.Contains(msg, "EntityNotFoundException") {
			return fmt.Errorf("%w: %s", ErrNotFound, msg)
		}
		return fmt.Errorf("glue: %s: %s: %s", target, resp.Status, msg)
	}
	if out != nil {
		return json.Unmarshal(payload, out)
	}
	return nil
}

// GlueTable is what a replicator wants to know about a Glue table.
type GlueTable struct {
	Database         string
	Name             string
	MetadataLocation string
	TableType        string
}

// Tables lists a database's Iceberg tables.
func (g *GlueCatalog) Tables(ctx context.Context, database string) ([]GlueTable, error) {
	var out []GlueTable
	next := ""
	for {
		body := map[string]any{"DatabaseName": database, "MaxResults": 100}
		if next != "" {
			body["NextToken"] = next
		}
		var reply struct {
			TableList []struct {
				Name       string            `json:"Name"`
				Parameters map[string]string `json:"Parameters"`
			} `json:"TableList"`
			NextToken string `json:"NextToken"`
		}
		if err := g.call(ctx, "GetTables", body, &reply); err != nil {
			return nil, err
		}
		for _, t := range reply.TableList {
			if strings.EqualFold(t.Parameters["table_type"], "ICEBERG") && t.Parameters["metadata_location"] != "" {
				out = append(out, GlueTable{Database: database, Name: t.Name, MetadataLocation: t.Parameters["metadata_location"], TableType: t.Parameters["table_type"]})
			}
		}
		if reply.NextToken == "" {
			return out, nil
		}
		next = reply.NextToken
	}
}

// Table returns one table's metadata location.
func (g *GlueCatalog) Table(ctx context.Context, database, name string) (GlueTable, error) {
	var reply struct {
		Table struct {
			Name       string            `json:"Name"`
			Parameters map[string]string `json:"Parameters"`
		} `json:"Table"`
	}
	if err := g.call(ctx, "GetTable", map[string]any{"DatabaseName": database, "Name": name}, &reply); err != nil {
		return GlueTable{}, err
	}
	return GlueTable{Database: database, Name: reply.Table.Name, MetadataLocation: reply.Table.Parameters["metadata_location"], TableType: reply.Table.Parameters["table_type"]}, nil
}

// EnsureDatabase creates the database when Glue lacks it.
func (g *GlueCatalog) EnsureDatabase(ctx context.Context, database string) error {
	err := g.call(ctx, "GetDatabase", map[string]any{"Name": database}, nil)
	if err == nil {
		return nil
	}
	if !errors.Is(err, ErrNotFound) {
		return err
	}
	return g.call(ctx, "CreateDatabase", map[string]any{"DatabaseInput": map[string]any{"Name": database}}, nil)
}

// SetMetadataLocation points a Glue Iceberg table at a metadata file — the
// way an Iceberg commit reaches Glue — creating the table when it is new.
// previous is the location the table held before, or empty for a new one.
func (g *GlueCatalog) SetMetadataLocation(ctx context.Context, database, name, location, previous, tableLocation string) error {
	params := map[string]string{"table_type": "ICEBERG", "metadata_location": location}
	if previous != "" {
		params["previous_metadata_location"] = previous
	}
	input := map[string]any{
		"Name": name, "TableType": "EXTERNAL_TABLE", "Parameters": params,
		"StorageDescriptor": map[string]any{"Location": tableLocation, "Columns": []any{}},
	}
	if previous == "" {
		return g.call(ctx, "CreateTable", map[string]any{"DatabaseName": database, "TableInput": input}, nil)
	}
	return g.call(ctx, "UpdateTable", map[string]any{"DatabaseName": database, "TableInput": input}, nil)
}
