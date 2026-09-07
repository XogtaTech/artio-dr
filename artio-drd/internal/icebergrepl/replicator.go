// Package icebergrepl keeps an Iceberg lake in one cloud current from an
// Iceberg lake in another, from the tables' own snapshot logs: each new
// snapshot's files are copied, its manifests and metadata rewritten for the
// other lake's locations, and the snapshot committed to the other catalog.
// Either direction: the sides are a catalog and a store each.
package icebergrepl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// Config is one replication: a source and a target, which namespaces, how
// their names map.
type Config struct {
	Source struct {
		Catalog    CatalogConfig `yaml:"catalog"`
		Store      StoreConfig   `yaml:"store"`
		Namespaces []string      `yaml:"namespaces"`
		Tables     []string      `yaml:"tables"` // namespace.table; empty means every table of the namespaces
	} `yaml:"source"`
	Target struct {
		Catalog         CatalogConfig `yaml:"catalog"`
		Store           StoreConfig   `yaml:"store"`
		NamespaceSuffix string        `yaml:"namespaceSuffix"`
	} `yaml:"target"`
	StateFile      string `yaml:"stateFile"`
	PollIntervalMS int    `yaml:"pollIntervalMs"`
	CopyWorkers    int    `yaml:"copyWorkers"`
}

// State is what the replicator remembers between runs: per table, the last
// metadata location it brought the target to.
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
	GetStream(ctx context.Context, key string) (io.ReadCloser, error)
	Exists(ctx context.Context, key string) (bool, error)
	Length(ctx context.Context, key string) (int64, error)
	Put(ctx context.Context, key string, body []byte, contentType string) error
	PutStream(ctx context.Context, key string, body io.Reader, contentType string) (cloud.UploadResult, error)
}

// Replicator holds the two sides and the state.
type Replicator struct {
	Config   Config
	Source   SourceCatalog
	Target   TargetCatalog
	SrcStore Store
	DstStore Store
	bucket   iceberg.Rewrites // the bucket-wide map; a table adds its own in front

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

// openCatalog builds one side's catalog. The kinds are the servers the
// replicator speaks: Glue, and any Iceberg REST server — BigLake, Databricks
// Unity Catalog, Snowflake, Polaris — through one client whose vendor
// defaults openREST resolves.
func openCatalog(c CatalogConfig, store StoreConfig) (side, error) {
	switch strings.ToLower(c.Kind) {
	case "glue", "":
		return openGlue(c, store)
	case "rest", "biglake", "databricks", "snowflake":
		return openREST(c)
	}
	return nil, fmt.Errorf("catalog kind %q: glue, rest, biglake, databricks or snowflake", c.Kind)
}

// side is what both directions see of one catalog: listed as a source,
// committed to as a target.
type side interface {
	SourceCatalog
	TargetCatalog
}

// New builds the replicator from a config.
func New(cfg Config) (*Replicator, error) {
	cfg.Source.Store, cfg.Target.Store = cfg.Source.Store.normalized(), cfg.Target.Store.normalized()
	r := &Replicator{Config: cfg, Log: log.New(os.Stderr, "artio-iceberg: ", log.LstdFlags)}
	var err error
	if r.SrcStore, err = openStore(cfg.Source.Store); err != nil {
		return nil, fmt.Errorf("source store: %w", err)
	}
	if r.DstStore, err = openStore(cfg.Target.Store); err != nil {
		return nil, fmt.Errorf("target store: %w", err)
	}
	src, err := openCatalog(cfg.Source.Catalog, cfg.Source.Store)
	if err != nil {
		return nil, fmt.Errorf("source catalog: %w", err)
	}
	r.Source = src
	dst, err := openCatalog(cfg.Target.Catalog, cfg.Target.Store)
	if err != nil {
		return nil, fmt.Errorf("target catalog: %w", err)
	}
	r.Target = dst
	if cfg.Target.Catalog.Location == "" {
		return nil, errors.New("target.catalog.location is required: where the target catalog keeps its tables")
	}
	dstPrefix := cfg.Target.Store.Scheme() + "://" + cfg.Target.Store.Bucket + "/"
	if p := strings.Trim(cfg.Target.Store.Prefix, "/"); p != "" {
		dstPrefix += p + "/"
	}
	r.bucket = iceberg.Rewrites{{From: cfg.Source.Store.Scheme() + "://" + cfg.Source.Store.Bucket + "/", To: dstPrefix}}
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
	if bucket != r.Config.Source.Store.Bucket {
		return "", fmt.Errorf("location %q is not in the source bucket %s", location, r.Config.Source.Store.Bucket)
	}
	return key, nil
}

func (r *Replicator) dstKey(rw iceberg.Rewrites, location string) (string, error) {
	target := rw.Apply(location)
	bucket, key, err := keyOf(target)
	if err != nil {
		return "", err
	}
	if bucket != r.Config.Target.Store.Bucket {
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
	// Streamed: a data file is never whole in memory, so a pod's memory is
	// the workers' chunks, not the workers' files.
	body, err := r.SrcStore.GetStream(ctx, src)
	if err != nil {
		return 0, false, fmt.Errorf("read %s: %w", location, err)
	}
	defer body.Close()
	counted := &countingReader{r: body}
	if _, err := r.DstStore.PutStream(ctx, dst, counted, ""); err != nil {
		return 0, false, fmt.Errorf("write %s: %w", rw.Apply(location), err)
	}
	return counted.n, true, nil
}

type countingReader struct {
	r io.Reader
	n int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	return n, err
}

// rewriteAvro copies a manifest or manifest list with its locations
// rewritten, unless the target already holds it, and returns the file as
// read from the source — the paths to read next are the source's.
func (r *Replicator) rewriteAvro(ctx context.Context, rw iceberg.Rewrites, location string) (*iceberg.AvroFile, error) {
	src, err := r.srcKey(location)
	if err != nil {
		return nil, err
	}
	dst, err := r.dstKey(rw, location)
	if err != nil {
		return nil, err
	}
	body, err := r.SrcStore.Get(ctx, src)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", location, err)
	}
	f, err := iceberg.ReadAvro(body)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	if ok, err := r.DstStore.Exists(ctx, dst); err == nil && ok {
		return f, nil
	}
	g, err := iceberg.ReadAvro(body)
	if err != nil {
		return nil, err
	}
	g.RewriteStrings(rw)
	out, err := g.WriteAvro()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	if err := r.DstStore.Put(ctx, dst, out, "avro/binary"); err != nil {
		return nil, fmt.Errorf("write %s: %w", rw.Apply(location), err)
	}
	return f, nil
}

// replicateSnapshot lands one snapshot's manifests and data files.
func (r *Replicator) replicateSnapshot(ctx context.Context, rw iceberg.Rewrites, snap iceberg.Snapshot, out *Outcome) error {
	list, err := r.rewriteAvro(ctx, rw, snap.ManifestList)
	if err != nil {
		return err
	}
	workers := r.Config.CopyWorkers
	if workers <= 0 {
		workers = 8
	}
	for _, mf := range list.ManifestFiles() {
		manifest, err := r.rewriteAvro(ctx, rw, mf.Path)
		if err != nil {
			return err
		}
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		for _, df := range manifest.DataFiles() {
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

func (r *Replicator) targetNamespace(ns string) string {
	return ns + r.Config.Target.NamespaceSuffix
}

// loadTarget returns the replica's metadata, or nil when there is no
// replica yet. A Glue target holds only the pointer; the file is read from
// the target store.
func (r *Replicator) loadTarget(ctx context.Context, namespace, table string) (*iceberg.TableMetadata, error) {
	meta, err := r.Target.Load(ctx, namespace, table)
	switch {
	case err == nil:
		return meta, nil
	case errors.Is(err, iceberg.ErrNotFound):
		return nil, nil
	case errors.Is(err, errLoadFromStore):
		_, key, kerr := keyOf(meta.Location)
		if kerr != nil {
			return nil, kerr
		}
		raw, rerr := r.DstStore.Get(ctx, key)
		if rerr != nil {
			return nil, fmt.Errorf("read the replica's metadata %s: %w", meta.Location, rerr)
		}
		return iceberg.ParseMetadata(raw)
	}
	return nil, err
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
	// The table's own location maps to where the target catalog keeps a
	// table of that name, and everything else in the bucket under the
	// target's prefix — so the reverse direction lands the other side's
	// files back on their own paths and copies only what is new.
	tableDir := r.Config.Target.Catalog.TableDir(tns, table)
	rw := iceberg.Rewrites{{From: strings.TrimSuffix(meta.Location, "/") + "/", To: tableDir + "/"}}
	rw = append(rw, r.bucket...)

	targetMeta, err := r.loadTarget(ctx, tns, table)
	if err != nil {
		out.Err = err
		return out
	}
	isNew := targetMeta == nil
	have := map[int64]bool{}
	if targetMeta != nil {
		for _, s := range targetMeta.Snapshots {
			have[s.ID] = true
		}
	}
	var pending []iceberg.Snapshot
	for _, s := range meta.SnapshotsInOrder() {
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
	if !isNew && len(pending) == 0 {
		r.remember(out.Table, meta.CurrentSnapshotID, metadataLocation)
		return out
	}
	// The metadata file itself, rewritten, beside the replica's data.
	dst, err := r.dstKey(rw, metadataLocation)
	if err != nil {
		out.Err = err
		return out
	}
	if ok, _ := r.DstStore.Exists(ctx, dst); !ok {
		if err := r.DstStore.Put(ctx, dst, rw.RewriteJSON(raw), "application/json"); err != nil {
			out.Err = fmt.Errorf("write metadata: %w", err)
			return out
		}
	}
	if isNew {
		if err := r.Target.EnsureNamespace(ctx, tns); err != nil {
			out.Err = err
			return out
		}
	}
	if err := r.Target.Commit(ctx, tns, table, meta, pending, rw, rw.Apply(metadataLocation), tableDir, isNew); err != nil {
		out.Err = fmt.Errorf("commit: %w", err)
		return out
	}
	out.Registered = isNew
	r.remember(out.Table, meta.CurrentSnapshotID, metadataLocation)
	return out
}

func (r *Replicator) remember(table string, snapshot int64, location string) {
	r.stateMu.Lock()
	r.state.Tables[table] = TableState{LastSnapshotID: snapshot, MetadataLocation: location, UpdatedAt: time.Now().UTC()}
	r.stateMu.Unlock()
}

// Tables lists what the source has to replicate.
func (r *Replicator) Tables(ctx context.Context) ([]TableRef, error) {
	var out []TableRef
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
	sort.Slice(out, func(i, j int) bool { return out[i].Namespace+out[i].Name < out[j].Namespace+out[j].Name })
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
		name := t.Namespace + "." + t.Name
		if st := r.state.Tables[name]; st.MetadataLocation == t.MetadataLocation && st.MetadataLocation != "" {
			outcomes = append(outcomes, Outcome{Table: name})
			continue // the pointer has not moved
		}
		started := time.Now()
		o := r.ReplicateTable(ctx, t.Namespace, t.Name, t.MetadataLocation)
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
