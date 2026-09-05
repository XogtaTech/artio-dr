// Package icebergrepl keeps an Iceberg lake in one cloud current from an
// Iceberg lake in another, from the tables' own snapshot logs: each new
// snapshot's files are copied, its manifests and metadata rewritten for the
// other lake's locations, and the snapshot committed to the other catalog.
package icebergrepl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"path"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// Config is one replication: a source catalog and store, a target catalog
// and store, which namespaces, and how their names map.
type Config struct {
	Source struct {
		Catalog struct {
			Kind   string `yaml:"kind"` // glue | rest
			Region string `yaml:"region"`
			URI    string `yaml:"uri"`
		} `yaml:"catalog"`
		S3 struct {
			Bucket          string `yaml:"bucket"`
			Region          string `yaml:"region"`
			Endpoint        string `yaml:"endpoint"`
			AccessKeyID     string `yaml:"accessKeyId"`
			SecretAccessKey string `yaml:"secretAccessKey"`
			SessionToken    string `yaml:"sessionToken"`
			PathStyle       bool   `yaml:"pathStyle"`
		} `yaml:"s3"`
		Namespaces []string `yaml:"namespaces"`
		Tables     []string `yaml:"tables"` // namespace.table; empty means every table of the namespaces
	} `yaml:"source"`
	Target struct {
		Catalog struct {
			URI               string `yaml:"uri"`
			Warehouse         string `yaml:"warehouse"`
			Project           string `yaml:"project"`
			ServiceAccountKey string `yaml:"serviceAccountKey"`
			// Location is the catalog\'s own storage location (BigLake\'s default
			// location): a registered table\'s metadata must live under
			// <location>/<namespace>/<table>/.
			Location string `yaml:"location"`
		} `yaml:"catalog"`
		GCS struct {
			Bucket            string `yaml:"bucket"`
			Prefix            string `yaml:"prefix"`
			ServiceAccountKey string `yaml:"serviceAccountKey"`
			Endpoint          string `yaml:"endpoint"`
		} `yaml:"gcs"`
		NamespaceSuffix string `yaml:"namespaceSuffix"`
	} `yaml:"target"`
	StateFile      string `yaml:"stateFile"`
	PollIntervalMS int    `yaml:"pollIntervalMs"`
	CopyWorkers    int    `yaml:"copyWorkers"`
}

// State is what the replicator remembers between runs: per table, the last
// snapshot it committed to the target.
type State struct {
	Tables map[string]TableState `json:"tables"`
}

// TableState is one table's position.
type TableState struct {
	LastSnapshotID   int64     `json:"lastSnapshotId"`
	MetadataLocation string    `json:"metadataLocation"`
	UpdatedAt        time.Time `json:"updatedAt"`
}

// Store is what a replicator needs from each side's object store.
type Store interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Exists(ctx context.Context, key string) (bool, error)
	Length(ctx context.Context, key string) (int64, error)
	Put(ctx context.Context, key string, body []byte, contentType string) error
}

// Replicator holds the clients and the state.
type Replicator struct {
	Config   Config
	Source   *iceberg.GlueCatalog
	SrcRest  *iceberg.RESTCatalog
	Target   *iceberg.RESTCatalog
	SrcStore Store
	DstStore Store
	Rewrite  iceberg.Rewrites // the bucket-wide map; a table adds its own in front

	state   State
	stateMu sync.Mutex
	Log     *log.Logger
}

// Outcome is what one pass did to one table.
type Outcome struct {
	Table            string
	SnapshotsApplied int
	FilesCopied      int
	BytesCopied      int64
	Registered       bool
	Err              error
}

// New builds the replicator from a config.
func New(cfg Config) (*Replicator, error) {
	r := &Replicator{Config: cfg, Log: log.New(os.Stderr, "artio-iceberg: ", log.LstdFlags)}
	s3, err := cloud.NewS3Client(cloud.S3Config{
		Endpoint: cfg.Source.S3.Endpoint, Region: cfg.Source.S3.Region, Bucket: cfg.Source.S3.Bucket,
		AccessKeyID: cfg.Source.S3.AccessKeyID, SecretAccessKey: cfg.Source.S3.SecretAccessKey,
		SessionToken: cfg.Source.S3.SessionToken, PathStyle: cfg.Source.S3.PathStyle,
	})
	if err != nil {
		return nil, err
	}
	r.SrcStore = s3
	// The target's identity: a service account's key when one is named;
	// otherwise the metadata server's — a pod under Workload Identity, a VM
	// with a service account — which is how the replicator runs in the cloud.
	var key []byte
	if cfg.Target.GCS.ServiceAccountKey != "" {
		if key, err = os.ReadFile(cfg.Target.GCS.ServiceAccountKey); err != nil {
			return nil, fmt.Errorf("target gcs key: %w", err)
		}
	}
	gcsCfg := cloud.GCSConfig{Bucket: cfg.Target.GCS.Bucket, Endpoint: cfg.Target.GCS.Endpoint, Auth: cloud.GCSAuthMetadata}
	if key != nil {
		gcsCfg.Auth, gcsCfg.ServiceAccountJSON = cloud.GCSAuthServiceAccount, key
	}
	gcs, err := cloud.NewGCSClient(gcsCfg)
	if err != nil {
		return nil, err
	}
	r.DstStore = gcs
	catKey := key
	if cfg.Target.Catalog.ServiceAccountKey != "" && cfg.Target.Catalog.ServiceAccountKey != cfg.Target.GCS.ServiceAccountKey {
		if catKey, err = os.ReadFile(cfg.Target.Catalog.ServiceAccountKey); err != nil {
			return nil, fmt.Errorf("target catalog key: %w", err)
		}
	}
	r.Target = &iceberg.RESTCatalog{
		URI: cfg.Target.Catalog.URI, Warehouse: cfg.Target.Catalog.Warehouse,
		Tokens:  &cloud.GoogleTokenSource{ServiceAccountJSON: catKey, Scope: "https://www.googleapis.com/auth/cloud-platform"},
		Headers: map[string]string{"x-goog-user-project": cfg.Target.Catalog.Project},
	}
	switch strings.ToLower(cfg.Source.Catalog.Kind) {
	case "glue", "":
		r.Source = &iceberg.GlueCatalog{Region: cfg.Source.Catalog.Region, Credentials: cloud.AWSCredentials{
			AccessKeyID: cfg.Source.S3.AccessKeyID, SecretAccessKey: cfg.Source.S3.SecretAccessKey, SessionToken: cfg.Source.S3.SessionToken}}
	default:
		return nil, fmt.Errorf("source catalog kind %q: glue is what this version reads", cfg.Source.Catalog.Kind)
	}
	dstPrefix := "gs://" + cfg.Target.GCS.Bucket + "/"
	if p := strings.Trim(cfg.Target.GCS.Prefix, "/"); p != "" {
		dstPrefix += p + "/"
	}
	r.Rewrite = iceberg.Rewrites{{From: "s3://" + cfg.Source.S3.Bucket + "/", To: dstPrefix}}
	if err := r.loadState(); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *Replicator) loadState() error {
	r.state = State{Tables: map[string]TableState{}}
	if r.Config.StateFile == "" {
		return nil
	}
	raw, err := os.ReadFile(r.Config.StateFile)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, &r.state)
}

func (r *Replicator) saveState() error {
	if r.Config.StateFile == "" {
		return nil
	}
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	raw, _ := json.MarshalIndent(r.state, "", "  ")
	tmp := r.Config.StateFile + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, r.Config.StateFile)
}

// keyOf splits a location into bucket and key.
func keyOf(location string) (string, string, error) {
	i := strings.Index(location, "://")
	if i < 0 {
		return "", "", fmt.Errorf("location %q has no scheme", location)
	}
	rest := location[i+3:]
	slash := strings.Index(rest, "/")
	if slash < 0 {
		return rest, "", nil
	}
	return rest[:slash], rest[slash+1:], nil
}

func (r *Replicator) srcKey(location string) (string, error) {
	bucket, key, err := keyOf(location)
	if err != nil {
		return "", err
	}
	if bucket != r.Config.Source.S3.Bucket {
		return "", fmt.Errorf("location %q is not in the source bucket %s", location, r.Config.Source.S3.Bucket)
	}
	return key, nil
}

func (r *Replicator) dstKey(rw iceberg.Rewrites, location string) (string, error) {
	target := rw.Apply(location)
	bucket, key, err := keyOf(target)
	if err != nil {
		return "", err
	}
	if bucket != r.Config.Target.GCS.Bucket {
		return "", fmt.Errorf("location %q did not map into the target bucket (%s)", location, target)
	}
	return key, nil
}

// copyFile copies one object as it is, when the target does not already
// hold an object of that name and size.
func (r *Replicator) copyFile(ctx context.Context, rw iceberg.Rewrites, location string, size int64) (int64, bool, error) {
	src, err := r.srcKey(location)
	if err != nil {
		return 0, false, err
	}
	dst, err := r.dstKey(rw, location)
	if err != nil {
		return 0, false, err
	}
	if size > 0 {
		if have, err := r.DstStore.Length(ctx, dst); err == nil && have == size {
			return 0, false, nil
		}
	} else if ok, err := r.DstStore.Exists(ctx, dst); err == nil && ok {
		return 0, false, nil
	}
	body, err := r.SrcStore.Get(ctx, src)
	if err != nil {
		return 0, false, fmt.Errorf("read %s: %w", location, err)
	}
	if err := r.DstStore.Put(ctx, dst, body, ""); err != nil {
		return 0, false, fmt.Errorf("write %s: %w", rw.Apply(location), err)
	}
	return int64(len(body)), true, nil
}

// rewriteAvro copies a manifest or manifest list with its locations
// rewritten, unless the target already holds it.
func (r *Replicator) rewriteAvro(ctx context.Context, rw iceberg.Rewrites, location string) (*iceberg.AvroFile, bool, error) {
	src, err := r.srcKey(location)
	if err != nil {
		return nil, false, err
	}
	dst, err := r.dstKey(rw, location)
	if err != nil {
		return nil, false, err
	}
	body, err := r.SrcStore.Get(ctx, src)
	if err != nil {
		return nil, false, fmt.Errorf("read %s: %w", location, err)
	}
	f, err := iceberg.ReadAvro(body)
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", location, err)
	}
	if ok, err := r.DstStore.Exists(ctx, dst); err == nil && ok {
		return f, false, nil
	}
	f.RewriteStrings(rw)
	out, err := f.WriteAvro()
	if err != nil {
		return nil, false, fmt.Errorf("%s: %w", location, err)
	}
	if err := r.DstStore.Put(ctx, dst, out, "avro/binary"); err != nil {
		return nil, false, fmt.Errorf("write %s: %w", rw.Apply(location), err)
	}
	return f, true, nil
}

// replicateSnapshot lands one snapshot's manifests and data files.
func (r *Replicator) replicateSnapshot(ctx context.Context, rw iceberg.Rewrites, snap iceberg.Snapshot, out *Outcome) error {
	list, _, err := r.rewriteAvro(ctx, rw, snap.ManifestList)
	if err != nil {
		return err
	}
	// The manifest list was rewritten before its manifests were read: the
	// paths the list names on the source are the ones to read from.
	srcList, err := r.readSourceAvro(ctx, snap.ManifestList)
	if err != nil {
		return err
	}
	_ = list
	workers := r.Config.CopyWorkers
	if workers <= 0 {
		workers = 8
	}
	for _, mf := range srcList.ManifestFiles() {
		manifest, _, err := r.rewriteAvro(ctx, rw, mf.Path)
		if err != nil {
			return err
		}
		srcManifest, err := r.readSourceAvro(ctx, mf.Path)
		if err != nil {
			return err
		}
		_ = manifest
		files := srcManifest.DataFiles()
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		for _, df := range files {
			if df.Status == 2 { // deleted: the target's copy of an older snapshot already holds it
				continue
			}
			wg.Add(1)
			sem <- struct{}{}
			go func(df iceberg.DataFile) {
				defer wg.Done()
				defer func() { <-sem }()
				n, copied, err := r.copyFile(ctx, rw, df.Path, df.Size)
				mu.Lock()
				defer mu.Unlock()
				if err != nil && firstErr == nil {
					firstErr = err
				}
				if copied {
					out.FilesCopied++
					out.BytesCopied += n
				}
			}(df)
		}
		wg.Wait()
		if firstErr != nil {
			return firstErr
		}
	}
	return nil
}

func (r *Replicator) readSourceAvro(ctx context.Context, location string) (*iceberg.AvroFile, error) {
	src, err := r.srcKey(location)
	if err != nil {
		return nil, err
	}
	body, err := r.SrcStore.Get(ctx, src)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", location, err)
	}
	return iceberg.ReadAvro(body)
}

func (r *Replicator) targetNamespace(ns string) string {
	return ns + r.Config.Target.NamespaceSuffix
}

// ReplicateTable brings one table's replica to the source's current
// snapshot: every snapshot the replica lacks, in order, then the catalog.
func (r *Replicator) ReplicateTable(ctx context.Context, namespace, table, metadataLocation string) Outcome {
	out := Outcome{Table: namespace + "." + table}
	key, err := r.srcKey(metadataLocation)
	if err != nil {
		out.Err = err
		return out
	}
	raw, err := r.SrcStore.Get(ctx, key)
	if err != nil {
		out.Err = fmt.Errorf("read %s: %w", metadataLocation, err)
		return out
	}
	meta, err := iceberg.ParseMetadata(raw)
	if err != nil {
		out.Err = err
		return out
	}
	tns := r.targetNamespace(namespace)
	// The table's own location maps to where the target catalog expects a
	// table of that name — under its warehouse, by namespace and table —
	// and everything else in the bucket under the replica prefix.
	rw := iceberg.Rewrites{{
		From: strings.TrimSuffix(meta.Location, "/") + "/",
		To:   strings.TrimSuffix(r.Config.Target.Catalog.Location, "/") + "/" + tns + "/" + table + "/",
	}}
	rw = append(rw, r.Rewrite...)
	// Where the replica stands.
	_, targetMeta, err := r.Target.LoadTable(ctx, tns, table)
	registered := err == nil
	if err != nil && !errors.Is(err, iceberg.ErrNotFound) {
		out.Err = err
		return out
	}
	have := map[int64]bool{}
	if targetMeta != nil {
		for _, s := range targetMeta.Snapshots {
			have[s.ID] = true
		}
	}
	snapshots := meta.SnapshotsInOrder()
	var pending []iceberg.Snapshot
	for _, s := range snapshots {
		if !have[s.ID] {
			pending = append(pending, s)
		}
	}
	for _, s := range pending {
		if err := r.replicateSnapshot(ctx, rw, s, &out); err != nil {
			out.Err = fmt.Errorf("snapshot %d: %w", s.ID, err)
			return out
		}
		out.SnapshotsApplied++
	}
	// The metadata file itself, rewritten, beside the replica's data.
	dst, err := r.dstKey(rw, metadataLocation)
	if err != nil {
		out.Err = err
		return out
	}
	rewritten := rw.RewriteJSON(raw)
	if ok, _ := r.DstStore.Exists(ctx, dst); !ok {
		if err := r.DstStore.Put(ctx, dst, rewritten, "application/json"); err != nil {
			out.Err = fmt.Errorf("write metadata: %w", err)
			return out
		}
	}
	targetLocation := rw.Apply(metadataLocation)
	switch {
	case !registered:
		if err := r.Target.EnsureNamespace(ctx, tns); err != nil {
			out.Err = err
			return out
		}
		if err := r.Target.RegisterTable(ctx, tns, table, targetLocation); err != nil {
			out.Err = fmt.Errorf("register: %w", err)
			return out
		}
		out.Registered = true
	case len(pending) > 0:
		// The replica exists and the source moved on: add the new snapshots
		// and point the replica at the latest, schema first when it changed.
		updates := []map[string]any{}
		known := map[int]bool{}
		if targetMeta != nil {
			for _, raw := range targetMeta.Schemas {
				var probe struct {
					SchemaID int `json:"schema-id"`
				}
				if json.Unmarshal(raw, &probe) == nil {
					known[probe.SchemaID] = true
				}
			}
		}
		for _, s := range pending {
			if s.SchemaID != nil && !known[*s.SchemaID] {
				schema, err := meta.SchemaByID(s.SchemaID)
				if err != nil {
					out.Err = err
					return out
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
		updates = append(updates, map[string]any{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": meta.CurrentSnapshotID})
		if _, err := r.Target.CommitUpdates(ctx, tns, table, nil, updates); err != nil {
			out.Err = fmt.Errorf("commit: %w", err)
			return out
		}
	}
	r.stateMu.Lock()
	r.state.Tables[out.Table] = TableState{LastSnapshotID: meta.CurrentSnapshotID, MetadataLocation: metadataLocation, UpdatedAt: time.Now().UTC()}
	r.stateMu.Unlock()
	return out
}

// Tables lists what the source has to replicate.
func (r *Replicator) Tables(ctx context.Context) ([]iceberg.GlueTable, error) {
	var out []iceberg.GlueTable
	wanted := map[string]bool{}
	for _, t := range r.Config.Source.Tables {
		wanted[t] = true
	}
	for _, ns := range r.Config.Source.Namespaces {
		tables, err := r.Source.Tables(ctx, ns)
		if err != nil {
			return nil, err
		}
		for _, t := range tables {
			if len(wanted) == 0 || wanted[ns+"."+t.Name] {
				out = append(out, t)
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Database+out[i].Name < out[j].Database+out[j].Name })
	return out, nil
}

// Once runs one pass over every table.
func (r *Replicator) Once(ctx context.Context) ([]Outcome, error) {
	tables, err := r.Tables(ctx)
	if err != nil {
		return nil, err
	}
	var outcomes []Outcome
	for _, t := range tables {
		st := r.state.Tables[t.Database+"."+t.Name]
		if st.MetadataLocation == t.MetadataLocation && st.MetadataLocation != "" {
			outcomes = append(outcomes, Outcome{Table: t.Database + "." + t.Name})
			continue // the pointer has not moved
		}
		started := time.Now()
		o := r.ReplicateTable(ctx, t.Database, t.Name, t.MetadataLocation)
		if o.Err != nil {
			r.Log.Printf("%s: %v", o.Table, o.Err)
		} else {
			r.Log.Printf("%s: %d snapshot(s) applied, %d file(s) %s copied%s in %s", o.Table, o.SnapshotsApplied, o.FilesCopied, humanBytes(o.BytesCopied), map[bool]string{true: ", registered", false: ""}[o.Registered], time.Since(started).Round(time.Second))
		}
		outcomes = append(outcomes, o)
		if err := r.saveState(); err != nil {
			return outcomes, err
		}
	}
	return outcomes, nil
}

// Run polls until the context ends.
func (r *Replicator) Run(ctx context.Context) error {
	interval := time.Duration(r.Config.PollIntervalMS) * time.Millisecond
	if interval <= 0 {
		interval = 30 * time.Second
	}
	for {
		if _, err := r.Once(ctx); err != nil {
			r.Log.Printf("pass: %v", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(interval):
		}
	}
}

func humanBytes(n int64) string {
	switch {
	case n >= 1<<30:
		return fmt.Sprintf("(%.2f GB)", float64(n)/1e9)
	case n >= 1<<20:
		return fmt.Sprintf("(%.1f MB)", float64(n)/1e6)
	}
	return fmt.Sprintf("(%d B)", n)
}

var _ = path.Join
var _ = bytes.NewReader
