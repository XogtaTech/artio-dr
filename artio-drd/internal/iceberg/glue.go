package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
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
		client = &http.Client{Timeout: time.Minute}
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
