package icebergrepl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// The two sides of a replication, abstract: a catalog and a store each.
// Glue over S3 and BigLake (any Iceberg REST) over GCS are what exist; the
// replicator itself sees only these interfaces, in either direction.

// TableRef is a table the source has.
type TableRef struct {
	Namespace        string
	Name             string
	MetadataLocation string
}

// SourceCatalog lists a namespace's Iceberg tables with their metadata
// locations.
type SourceCatalog interface {
	Tables(ctx context.Context, namespace string) ([]TableRef, error)
}

// TargetCatalog is what a replica is committed to.
type TargetCatalog interface {
	// Load returns the replica's current metadata, or ErrNotFound.
	Load(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error)
	EnsureNamespace(ctx context.Context, namespace string) error
	// Commit makes the replica current: registered from the rewritten
	// metadata when it is new, else moved on by the pending snapshots.
	Commit(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, metadataLocation, tableLocation string, isNew bool) error
}

// CatalogConfig names one side's catalog.
type CatalogConfig struct {
	Kind              string `yaml:"kind"` // glue | rest
	Region            string `yaml:"region"`
	URI               string `yaml:"uri"`
	Warehouse         string `yaml:"warehouse"`
	Project           string `yaml:"project"`
	ServiceAccountKey string `yaml:"serviceAccountKey"`
	// Location is where this catalog keeps tables, and TableLayout how a
	// table's directory is named under it: "{ns}/{table}" for BigLake's
	// warehouse, "{ns}.db/{table}" for the demo's Glue convention. A target
	// needs both; a source needs neither.
	Location    string `yaml:"location"`
	TableLayout string `yaml:"tableLayout"`
}

// StoreConfig names one side's object store.
type StoreConfig struct {
	Kind              string `yaml:"kind"` // s3 | gcs
	Bucket            string `yaml:"bucket"`
	Region            string `yaml:"region"`
	Endpoint          string `yaml:"endpoint"`
	AccessKeyID       string `yaml:"accessKeyId"`
	SecretAccessKey   string `yaml:"secretAccessKey"`
	SessionToken      string `yaml:"sessionToken"`
	PathStyle         bool   `yaml:"pathStyle"`
	ServiceAccountKey string `yaml:"serviceAccountKey"`
	// Prefix is where a target keeps files that belong to no table
	// directory — the landed data files — beneath its bucket.
	Prefix string `yaml:"prefix"`
}

// Scheme is the URL scheme of the store's locations.
func (c StoreConfig) Scheme() string {
	if strings.EqualFold(c.Kind, "gcs") {
		return "gs"
	}
	return "s3"
}

// TableDir is where a target catalog keeps a table's directory.
func (c CatalogConfig) TableDir(namespace, table string) string {
	layout := c.TableLayout
	if layout == "" {
		layout = "{ns}/{table}"
	}
	rel := strings.NewReplacer("{ns}", namespace, "{table}", table).Replace(layout)
	return strings.TrimSuffix(c.Location, "/") + "/" + rel
}

// awsCredentials are the store's keys, or the process's — the environment
// or the pod's identity — when the config names none.
func (c StoreConfig) awsCredentials() (cloud.AWSCredentials, error) {
	if c.AccessKeyID != "" {
		return cloud.AWSCredentials{AccessKeyID: c.AccessKeyID, SecretAccessKey: c.SecretAccessKey, SessionToken: c.SessionToken}, nil
	}
	return cloud.AWSCredentialsFromEnvironment(context.Background())
}

func openStore(c StoreConfig) (Store, error) {
	switch strings.ToLower(c.Kind) {
	case "s3", "":
		creds, err := c.awsCredentials()
		if err != nil {
			return nil, err
		}
		return cloud.NewS3Client(cloud.S3Config{Endpoint: c.Endpoint, Region: c.Region, Bucket: c.Bucket,
			AccessKeyID: creds.AccessKeyID, SecretAccessKey: creds.SecretAccessKey, SessionToken: creds.SessionToken, PathStyle: c.PathStyle})
	case "gcs":
		cfg := cloud.GCSConfig{Bucket: c.Bucket, Endpoint: c.Endpoint, Auth: cloud.GCSAuthMetadata}
		if c.ServiceAccountKey != "" {
			key, err := os.ReadFile(c.ServiceAccountKey)
			if err != nil {
				return nil, fmt.Errorf("gcs key: %w", err)
			}
			cfg.Auth, cfg.ServiceAccountJSON = cloud.GCSAuthServiceAccount, key
		}
		return cloud.NewGCSClient(cfg)
	}
	return nil, fmt.Errorf("store kind %q: s3 or gcs", c.Kind)
}

func googleTokens(keyPath string) (*cloud.GoogleTokenSource, error) {
	ts := &cloud.GoogleTokenSource{Scope: "https://www.googleapis.com/auth/cloud-platform"}
	if keyPath != "" {
		key, err := os.ReadFile(keyPath)
		if err != nil {
			return nil, fmt.Errorf("catalog key: %w", err)
		}
		ts.ServiceAccountJSON = key
	}
	return ts, nil
}

// ---- Glue as a source and as a target

type glueSide struct{ cat *iceberg.GlueCatalog }

func openGlue(c CatalogConfig, store StoreConfig) (*glueSide, error) {
	creds, err := store.awsCredentials()
	if err != nil {
		return nil, err
	}
	return &glueSide{cat: &iceberg.GlueCatalog{Region: c.Region, Credentials: creds}}, nil
}

func (g *glueSide) Tables(ctx context.Context, namespace string) ([]TableRef, error) {
	tables, err := g.cat.Tables(ctx, namespace)
	if err != nil {
		return nil, err
	}
	out := make([]TableRef, 0, len(tables))
	for _, t := range tables {
		out = append(out, TableRef{Namespace: t.Database, Name: t.Name, MetadataLocation: t.MetadataLocation})
	}
	return out, nil
}

func (g *glueSide) Load(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error) {
	t, err := g.cat.Table(ctx, namespace, table)
	if err != nil {
		return nil, err
	}
	if t.MetadataLocation == "" {
		return nil, fmt.Errorf("%w: %s.%s is not an Iceberg table", iceberg.ErrNotFound, namespace, table)
	}
	return &iceberg.TableMetadata{Location: t.MetadataLocation}, errLoadFromStore
}

// errLoadFromStore tells the replicator the metadata has to be read from
// the store at the returned Location: Glue holds the pointer, not the file.
var errLoadFromStore = errors.New("read the metadata from the store")

func (g *glueSide) EnsureNamespace(ctx context.Context, namespace string) error {
	return g.cat.EnsureDatabase(ctx, namespace)
}

func (g *glueSide) Commit(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, metadataLocation, tableLocation string, isNew bool) error {
	previous := ""
	if !isNew {
		t, err := g.cat.Table(ctx, namespace, table)
		if err != nil {
			return err
		}
		previous = t.MetadataLocation
	}
	return g.cat.SetMetadataLocation(ctx, namespace, table, metadataLocation, previous, tableLocation)
}

// ---- an Iceberg REST catalog (BigLake) as a source and as a target

type restSide struct{ cat *iceberg.RESTCatalog }

func openREST(c CatalogConfig) (*restSide, error) {
	tokens, err := googleTokens(c.ServiceAccountKey)
	if err != nil {
		return nil, err
	}
	headers := map[string]string{}
	if c.Project != "" {
		headers["x-goog-user-project"] = c.Project
	}
	return &restSide{cat: &iceberg.RESTCatalog{URI: c.URI, Warehouse: c.Warehouse, Tokens: tokens, Headers: headers}}, nil
}

func (r *restSide) Tables(ctx context.Context, namespace string) ([]TableRef, error) {
	names, err := r.cat.ListTables(ctx, namespace)
	if err != nil {
		return nil, err
	}
	out := make([]TableRef, 0, len(names))
	for _, n := range names {
		loc, _, err := r.cat.LoadTable(ctx, namespace, n)
		if err != nil {
			return nil, err
		}
		out = append(out, TableRef{Namespace: namespace, Name: n, MetadataLocation: loc})
	}
	return out, nil
}

func (r *restSide) Load(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error) {
	_, meta, err := r.cat.LoadTable(ctx, namespace, table)
	if err != nil {
		return nil, err
	}
	return meta, nil
}

func (r *restSide) EnsureNamespace(ctx context.Context, namespace string) error {
	return r.cat.EnsureNamespace(ctx, namespace)
}

func (r *restSide) Commit(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, metadataLocation, tableLocation string, isNew bool) error {
	if isNew {
		return r.cat.RegisterTable(ctx, namespace, table, metadataLocation)
	}
	if len(pending) == 0 {
		return nil
	}
	target, err := r.Load(ctx, namespace, table)
	if err != nil {
		return err
	}
	known := map[int]bool{}
	for _, raw := range target.Schemas {
		var probe struct {
			SchemaID int `json:"schema-id"`
		}
		if json.Unmarshal(raw, &probe) == nil {
			known[probe.SchemaID] = true
		}
	}
	updates := []map[string]any{}
	for _, s := range pending {
		if s.SchemaID != nil && !known[*s.SchemaID] {
			schema, err := src.SchemaByID(s.SchemaID)
			if err != nil {
				return err
			}
			var schemaDoc any
			_ = json.Unmarshal(rw.RewriteJSON(schema), &schemaDoc)
			updates = append(updates, map[string]any{"action": "add-schema", "schema": schemaDoc})
			updates = append(updates, map[string]any{"action": "set-current-schema", "schema-id": -1})
			known[*s.SchemaID] = true
		}
		snapDoc := map[string]any{
			"snapshot-id": s.ID, "sequence-number": s.SequenceNumber, "timestamp-ms": s.TimestampMS,
			"manifest-list": rw.Apply(s.ManifestList), "summary": s.Summary,
		}
		if s.ParentID != nil {
			snapDoc["parent-snapshot-id"] = *s.ParentID
		}
		if s.SchemaID != nil {
			snapDoc["schema-id"] = *s.SchemaID
		}
		updates = append(updates, map[string]any{"action": "add-snapshot", "snapshot": snapDoc})
	}
	updates = append(updates, map[string]any{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": src.CurrentSnapshotID})
	_, err = r.cat.CommitUpdates(ctx, namespace, table, nil, updates)
	return err
}
