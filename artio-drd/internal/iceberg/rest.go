package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// TokenSource answers a bearer token for each request.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// RESTCatalog is a client for an Iceberg REST catalog — BigLake, Polaris,
// any server of the specification — with the few calls a replicator needs:
// the config handshake for the prefix, table lookup, namespace and table
// creation, register a table from a metadata file, and commit updates.
type RESTCatalog struct {
	URI       string
	Warehouse string
	Tokens    TokenSource
	Headers   map[string]string
	HTTP      *http.Client

	prefix string
	ready  bool
}

// ErrNotFound is a table or namespace the catalog does not have.
var ErrNotFound = errors.New("iceberg: not found")

type restError struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    int    `json:"code"`
	} `json:"error"`
}

func (c *RESTCatalog) client() *http.Client {
	if c.HTTP == nil {
		c.HTTP = &http.Client{Timeout: 2 * time.Minute}
	}
	return c.HTTP
}

func (c *RESTCatalog) do(ctx context.Context, method, path string, body any, out any) (int, error) {
	if !c.ready && path != "/v1/config" {
		if err := c.configure(ctx); err != nil {
			return 0, err
		}
	}
	var reader io.Reader
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			return 0, err
		}
		reader = bytes.NewReader(raw)
	}
	u := strings.TrimSuffix(c.URI, "/") + path
	if strings.HasPrefix(path, "/v1/") && path != "/v1/config" && c.prefix != "" {
		u = strings.TrimSuffix(c.URI, "/") + "/v1/" + c.prefix + strings.TrimPrefix(path, "/v1")
	}
	req, err := http.NewRequestWithContext(ctx, method, u, reader)
	if err != nil {
		return 0, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.Tokens != nil {
		tok, err := c.Tokens.Token(ctx)
		if err != nil {
			return 0, err
		}
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	for k, v := range c.Headers {
		req.Header.Set(k, v)
	}
	resp, err := c.client().Do(req)
	if err != nil {
		return 0, fmt.Errorf("iceberg: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if resp.StatusCode == http.StatusNotFound {
		return resp.StatusCode, fmt.Errorf("%w: %s", ErrNotFound, path)
	}
	if resp.StatusCode >= 300 {
		var e restError
		_ = json.Unmarshal(payload, &e)
		msg := e.Error.Message
		if msg == "" {
			msg = strings.TrimSpace(string(payload))
		}
		if len(msg) > 400 {
			msg = msg[:400]
		}
		return resp.StatusCode, fmt.Errorf("iceberg: %s %s: %s: %s", method, path, resp.Status, msg)
	}
	if out != nil && len(payload) > 0 {
		if err := json.Unmarshal(payload, out); err != nil {
			return resp.StatusCode, fmt.Errorf("iceberg: %s %s: reading the reply: %w", method, path, err)
		}
	}
	return resp.StatusCode, nil
}

func (c *RESTCatalog) configure(ctx context.Context) error {
	path := "/v1/config"
	if c.Warehouse != "" {
		path += "?warehouse=" + url.QueryEscape(c.Warehouse)
	}
	var reply struct {
		Overrides map[string]string `json:"overrides"`
		Defaults  map[string]string `json:"defaults"`
	}
	c.ready = true // the config call itself must not recurse
	if _, err := c.do(ctx, http.MethodGet, path, nil, &reply); err != nil {
		c.ready = false
		return err
	}
	if p := reply.Overrides["prefix"]; p != "" {
		c.prefix = strings.Trim(p, "/")
	} else if p := reply.Defaults["prefix"]; p != "" {
		c.prefix = strings.Trim(p, "/")
	}
	return nil
}

func nsPath(namespace string) string {
	return url.PathEscape(strings.ReplaceAll(namespace, ".", "\x1f"))
}

// LoadTable returns the table's metadata location and its metadata.
func (c *RESTCatalog) LoadTable(ctx context.Context, namespace, table string) (string, *TableMetadata, error) {
	var reply struct {
		MetadataLocation string          `json:"metadata-location"`
		Metadata         json.RawMessage `json:"metadata"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/v1/namespaces/"+nsPath(namespace)+"/tables/"+url.PathEscape(table), nil, &reply); err != nil {
		return "", nil, err
	}
	var meta *TableMetadata
	if len(reply.Metadata) > 0 {
		var err error
		if meta, err = ParseMetadata(reply.Metadata); err != nil {
			return "", nil, err
		}
	}
	return reply.MetadataLocation, meta, nil
}

// EnsureNamespace creates the namespace when the catalog lacks it.
func (c *RESTCatalog) EnsureNamespace(ctx context.Context, namespace string) error {
	status, err := c.do(ctx, http.MethodGet, "/v1/namespaces/"+nsPath(namespace), nil, nil)
	if err == nil {
		return nil
	}
	if status != http.StatusNotFound {
		return err
	}
	body := map[string]any{"namespace": strings.Split(namespace, "."), "properties": map[string]string{}}
	status, err = c.do(ctx, http.MethodPost, "/v1/namespaces", body, nil)
	if err != nil && status == http.StatusConflict {
		return nil
	}
	return err
}

// RegisterTable creates a table in the catalog from a metadata file that
// already exists in the lake — the first step of a replica.
func (c *RESTCatalog) RegisterTable(ctx context.Context, namespace, table, metadataLocation string) error {
	body := map[string]any{"name": table, "metadata-location": metadataLocation}
	_, err := c.do(ctx, http.MethodPost, "/v1/namespaces/"+nsPath(namespace)+"/register", body, nil)
	return err
}

// CommitUpdates applies a list of table updates (add-snapshot,
// set-current-snapshot, add-schema, …) with the given requirements.
func (c *RESTCatalog) CommitUpdates(ctx context.Context, namespace, table string, requirements, updates []map[string]any) (*TableMetadata, error) {
	if requirements == nil {
		requirements = []map[string]any{}
	}
	body := map[string]any{
		"identifier":   map[string]any{"namespace": strings.Split(namespace, "."), "name": table},
		"requirements": requirements,
		"updates":      updates,
	}
	var reply struct {
		MetadataLocation string          `json:"metadata-location"`
		Metadata         json.RawMessage `json:"metadata"`
	}
	if _, err := c.do(ctx, http.MethodPost, "/v1/namespaces/"+nsPath(namespace)+"/tables/"+url.PathEscape(table), body, &reply); err != nil {
		return nil, err
	}
	if len(reply.Metadata) == 0 {
		return nil, nil
	}
	return ParseMetadata(reply.Metadata)
}

// DropTable removes a table from the catalog, keeping its files.
func (c *RESTCatalog) DropTable(ctx context.Context, namespace, table string) error {
	_, err := c.do(ctx, http.MethodDelete, "/v1/namespaces/"+nsPath(namespace)+"/tables/"+url.PathEscape(table), nil, nil)
	return err
}

// ListTables names the tables of a namespace.
func (c *RESTCatalog) ListTables(ctx context.Context, namespace string) ([]string, error) {
	var reply struct {
		Identifiers []struct {
			Namespace []string `json:"namespace"`
			Name      string   `json:"name"`
		} `json:"identifiers"`
	}
	if _, err := c.do(ctx, http.MethodGet, "/v1/namespaces/"+nsPath(namespace)+"/tables", nil, &reply); err != nil {
		return nil, err
	}
	out := make([]string, 0, len(reply.Identifiers))
	for _, id := range reply.Identifiers {
		out = append(out, id.Name)
	}
	return out, nil
}
