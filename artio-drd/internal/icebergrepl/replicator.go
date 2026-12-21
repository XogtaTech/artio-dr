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
	"github.com/xogtatech/artio-dr/artio-drd/internal/safepath"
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
		// NamespaceMap renames a source namespace on the way over, for the
		// namespaces whose name on the other side is not the source's with a
		// suffix — a Glue database and a Unity schema need not agree.
		NamespaceMap map[string]string `yaml:"namespaceMap"`
	} `yaml:"target"`
	StateFile      string `yaml:"stateFile"`
	PollIntervalMS int    `yaml:"pollIntervalMs"`
	CopyWorkers    int    `yaml:"copyWorkers"`
}

// State is what the replicator remembers between runs: per table, the last
// metadata location it brought the target to, and the metadata it refused.
type State struct {
	Tables map[string]TableState `json:"tables"`
	// Refused is each table whose current metadata names a location that
	// would step outside the replica (SkipUnsafeLocation). The table is not
	// replayed from that metadata, and not retried until its pointer moves.
	Refused map[string]Refusal `json:"refused,omitempty"`
}

// SkipUnsafeLocation is the reason a table is skipped when a location the
// rewrite owns carries a path that would step outside the target: a dot
// segment, an empty segment, a separator or backslash inside a segment,
// percent-encoded traversal or double encoding — in the metadata file, a
// manifest list or a manifest. The same rule, and the same name, as the
// metastore stream's.
const SkipUnsafeLocation = "unsafe-location"

// Refusal records a table skipped as SkipUnsafeLocation.
type Refusal struct {
	Reason           string    `json:"reason"`
	MetadataLocation string    `json:"metadataLocation"`
	Detail           string    `json:"detail"`
	At               time.Time `json:"at"`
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
	// Skipped is SkipUnsafeLocation when the table was refused: nothing of
	// it was committed to the target catalog. Err is nil then; Detail says
	// which location and why.
	Skipped string
	Detail  string
	Err     error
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
	if err := r.loadState(); err != nil {
		return nil, err
	}
	return r, nil
}

// dstPrefix is where everything outside a table's own directory lands on the
// target; a table adds its own map in front of it.
func (r *Replicator) dstPrefix() string {
	prefix := r.Config.Target.Store.Scheme() + "://" + r.Config.Target.Store.Bucket + "/"
	if p := strings.Trim(r.Config.Target.Store.Prefix, "/"); p != "" {
		prefix += p + "/"
	}
	return prefix
}

func (r *Replicator) loadState() error {
	r.state = State{Tables: map[string]TableState{}, Refused: map[string]Refusal{}}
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
	if err := json.Unmarshal(raw, &r.state); err != nil {
		return err
	}
	if r.state.Tables == nil {
		r.state.Tables = map[string]TableState{}
	}
	if r.state.Refused == nil {
		r.state.Refused = map[string]Refusal{}
	}
	return nil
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

// keyOf splits a location into bucket and key. The key is checked segment by
// segment (safepath) and never cleaned: a location that would reach another
// key than the one it spells — "a/../b", "a//b", "%2e%2e" — is refused, on
// the source as on the target.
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
	key := rest[slash+1:]
	if _, err := safepath.Segments("/"+key, false); err != nil {
		return "", "", &iceberg.UnsafeLocation{Location: location, Err: safepath.Relabel(err, location)}
	}
	return rest[:slash], key, nil
}

func (s *sourceSide) key(location string) (string, error) {
	bucket, key, err := keyOf(location)
	if err != nil {
		return "", err
	}
	if bucket != s.bucket {
		return "", fmt.Errorf("location %q is not in the source bucket %s", location, s.bucket)
	}
	return key, nil
}

func (rep *replica) key(location string) (string, error) {
	target, err := rep.rw.Apply(location)
	if err != nil {
		return "", err
	}
	bucket, key, err := keyOf(target)
	if err != nil {
		return "", err
	}
	if bucket != rep.bucket {
		return "", fmt.Errorf("location %q did not map into the target bucket (%s)", location, target)
	}
	return key, nil
}

// copyFile copies one object, when the target does not already hold it.
//
// It comes across as it is, unless the replica can only name a data file's
// columns by their Iceberg field ids and this file carries none — then the
// copy is what gives them to it, streaming, and the length it lands at is not
// the length it left at. That length is returned so the manifest can be made
// to agree with it; zero means the file is the size the source said.
func (r *Replicator) copyFile(ctx context.Context, src *sourceSide, rep *replica, file iceberg.DataFile) (copied int64, landed int64, did bool, err error) {
	location, size := file.Path, file.Size
	from, err := src.key(location)
	if err != nil {
		return 0, 0, false, err
	}
	to, err := rep.key(location)
	if err != nil {
		return 0, 0, false, err
	}
	ids := rep.idsFor(file)
	stamping := ids != nil && strings.HasSuffix(strings.ToLower(location), ".parquet")
	switch {
	case stamping:
		// The size it would land at is not known without doing the work, so
		// what is already there is taken at whatever length it has — which is
		// the length the manifest must then carry.
		if have, err := rep.store.Length(ctx, to); err == nil && have > 0 {
			return 0, have, false, nil
		}
	case size > 0:
		if have, err := rep.store.Length(ctx, to); err == nil && have == size {
			return 0, 0, false, nil
		}
	default:
		if ok, err := rep.store.Exists(ctx, to); err == nil && ok {
			return 0, 0, false, nil
		}
	}
	// Streamed: a data file is never whole in memory, so a pod's memory is
	// the workers' chunks, not the workers' files.
	body, err := src.store.GetStream(ctx, from)
	if err != nil {
		return 0, 0, false, fmt.Errorf("read %s: %w", location, err)
	}
	defer body.Close()
	counted := &countingReader{r: body}
	if !stamping {
		if _, err := rep.store.PutStream(ctx, to, counted, ""); err != nil {
			return 0, 0, false, fmt.Errorf("write %s (from %s): %w", to, location, err)
		}
		return counted.n, 0, true, nil
	}
	// The rewrite runs beside the upload and the bytes pass through a pipe:
	// the stamped copy is never assembled anywhere, which is the same promise
	// the plain copy makes.
	pr, pw := io.Pipe()
	type stamp struct {
		n   int64
		err error
	}
	done := make(chan stamp, 1)
	go func() {
		n, _, err := iceberg.StampFieldIDs(pw, counted, size, ids)
		pw.CloseWithError(err)
		done <- stamp{n, err}
	}()
	_, perr := rep.store.PutStream(ctx, to, pr, "")
	// Closing the read half is what stops the rewrite if the upload gave up,
	// rather than leaving it blocked on a reader that has gone.
	_ = pr.CloseWithError(perr)
	stamped := <-done
	if stamped.err != nil {
		return 0, 0, false, fmt.Errorf("stamp %s with the replica's field ids: %w", location, stamped.err)
	}
	if perr != nil {
		return 0, 0, false, fmt.Errorf("write %s (from %s): %w", to, location, perr)
	}
	return counted.n, stamped.n, true, nil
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
//
// sizes, when a copy changed a data file's length, corrects the entries that
// name those files. It is keyed by the source's paths, which is what the
// manifest still holds when it is applied.
func (r *Replicator) rewriteAvro(ctx context.Context, src *sourceSide, rep *replica, location string, sizes map[string]int64, rowIDs map[string]int64, referenced string) (*iceberg.AvroFile, error) {
	from, err := src.key(location)
	if err != nil {
		return nil, err
	}
	to, err := rep.key(location)
	if err != nil {
		return nil, err
	}
	body, err := src.store.Get(ctx, from)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", location, err)
	}
	f, err := iceberg.ReadAvro(body)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	if ok, err := rep.store.Exists(ctx, to); err == nil && ok {
		return f, nil
	}
	g, err := iceberg.ReadAvro(body)
	if err != nil {
		return nil, err
	}
	g.SetDataFileSizes(sizes)
	if err := g.SetManifestRowIDs(rowIDs); err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	if rep.rowLineage {
		if err := g.SetDeleteReferencedFile(referenced); err != nil {
			return nil, fmt.Errorf("%s: %w", location, err)
		}
	}
	if rep.downgrading {
		// The other direction: a version 3 source into a target that is
		// still at version 2, which keeps its version and so cannot be given
		// the fields version 3 added.
		n, err := g.DropRowLineage()
		if err != nil {
			return nil, fmt.Errorf("%s cannot be written at format version %d: %w", location, rep.formatVersion, err)
		}
		if n > 0 {
			r.Log.Printf("%s: %d format version 3 field(s) dropped; the replica stays at format version %d", location, n, rep.formatVersion)
		}
	}
	// The schema the Iceberg specification fixes, on every target: a source
	// written in Avro's canonical form dropped the logical type that says an
	// array of key/value records is a map, and a copy of it is refused by any
	// reader that goes by the specification rather than by what it is handed.
	if n := g.RepairManifestSchema(); n > 0 {
		r.Log.Printf("%s: the source wrote %d of the schema's annotations away; the copy puts them back", location, n)
	}
	if n := g.RepairStringBounds(rep.stringColumns); n > 0 {
		r.Log.Printf("%s: %d string bound(s) were not valid UTF-8 and were cut back to a whole character", location, n)
	}
	if err := g.RewriteStrings(rep.rw); err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	out, err := g.WriteAvro()
	if err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	if err := rep.store.Put(ctx, to, out, "avro/binary"); err != nil {
		return nil, fmt.Errorf("write %s (from %s): %w", to, location, err)
	}
	return f, nil
}

// replicateSnapshot lands one snapshot's manifests and data files.
//
// A manifest is read from the source, its files are copied, and only then is
// it written: a copy that had to give a file the replica's field ids left it
// a different length, and the manifest that names it has to say so before
// anything reads either.
func (r *Replicator) replicateSnapshot(ctx context.Context, src *sourceSide, rep *replica, snap iceberg.Snapshot, out *Outcome) error {
	list, err := r.readAvro(ctx, src, snap.ManifestList)
	if err != nil {
		return err
	}
	manifests := list.ManifestFiles()
	// A replica that gives every row an id has to say where each manifest's
	// rows begin, and a delete entry has to name a data file. Both are read
	// off the snapshot before anything is written, because both are about the
	// snapshot as a whole rather than about one manifest.
	rowIDs, dataFile := map[string]int64{}, ""
	if rep.rowLineage {
		rowIDs = rep.assignRowIDs(snap, manifests)
		if dataFile, err = r.snapshotDataFile(ctx, src, rep, manifests); err != nil {
			return err
		}
	}
	workers := r.Config.CopyWorkers
	if workers <= 0 {
		workers = 8
	}
	for _, mf := range manifests {
		manifest, err := r.readAvro(ctx, src, mf.Path)
		if err != nil {
			return err
		}
		sem := make(chan struct{}, workers)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var firstErr error
		landed := map[string]int64{}
		for _, df := range manifest.DataFiles() {
			if df.Status == 2 { // deleted: the target's copy of an older snapshot already holds it
				continue
			}
			wg.Add(1)
			sem <- struct{}{}
			go func(df iceberg.DataFile) {
				defer wg.Done()
				defer func() { <-sem }()
				n, size, copied, err := r.copyFile(ctx, src, rep, df)
				mu.Lock()
				defer mu.Unlock()
				if err != nil && firstErr == nil {
					firstErr = err
				}
				if size > 0 && size != df.Size {
					landed[df.Path] = size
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
		if _, err := r.rewriteAvro(ctx, src, rep, mf.Path, landed, nil, dataFile); err != nil {
			return err
		}
	}
	if _, err := r.rewriteAvro(ctx, src, rep, snap.ManifestList, nil, rowIDs, ""); err != nil {
		return err
	}
	return nil
}

// assignRowIDs decides where one snapshot's rows begin.
//
// The replica is the one counting: it says what row id comes next, and each
// manifest the snapshot adds takes a range as wide as the rows it adds. A
// manifest carried over from an earlier snapshot keeps the range it was given
// then, which is what makes the same file mean the same rows in every
// snapshot that names it. Arithmetic only — nothing here reads anything.
func (rep *replica) assignRowIDs(snap iceberg.Snapshot, manifests []iceberg.ManifestFile) map[string]int64 {
	rowIDs := make(map[string]int64, len(manifests))
	first, added := rep.nextRowID, int64(0)
	for _, mf := range manifests {
		if known, ok := rep.manifestRowID[mf.Path]; ok {
			rowIDs[mf.Path] = known
			continue
		}
		rep.manifestRowID[mf.Path] = rep.nextRowID
		rowIDs[mf.Path] = rep.nextRowID
		if mf.AddedSnapshotID != snap.ID {
			// A manifest this run never saw added — the replica is catching
			// up from a snapshot that is not the table's first. It begins
			// where the count stands and claims nothing.
			continue
		}
		rep.nextRowID += mf.AddedRows
		added += mf.AddedRows
	}
	rep.rowRanges[snap.ID] = RowRange{First: first, Added: added}
	return rowIDs
}

// snapshotDataFile is a data file of this snapshot, which is what its delete
// entries have to name. A snapshot whose manifests are all deletes names none
// of its own, and the last one the replica saw stands in.
func (r *Replicator) snapshotDataFile(ctx context.Context, src *sourceSide, rep *replica, manifests []iceberg.ManifestFile) (string, error) {
	for _, mf := range manifests {
		if mf.Content != 0 {
			continue
		}
		manifest, err := r.readAvro(ctx, src, mf.Path)
		if err != nil {
			return "", err
		}
		for _, df := range manifest.DataFiles() {
			if df.Content == 0 && df.Status != 2 {
				target, err := rep.rw.Apply(df.Path)
				if err != nil {
					return "", err
				}
				rep.lastDataFile = target
				return rep.lastDataFile, nil
			}
		}
	}
	return rep.lastDataFile, nil
}

// readAvro reads a manifest or manifest list from the source and writes
// nothing.
func (r *Replicator) readAvro(ctx context.Context, src *sourceSide, location string) (*iceberg.AvroFile, error) {
	from, err := src.key(location)
	if err != nil {
		return nil, err
	}
	body, err := src.store.Get(ctx, from)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", location, err)
	}
	f, err := iceberg.ReadAvro(body)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", location, err)
	}
	return f, nil
}

func (r *Replicator) targetNamespace(ns string) string {
	if mapped, ok := r.Config.Target.NamespaceMap[ns]; ok && mapped != "" {
		return mapped
	}
	return ns + r.Config.Target.NamespaceSuffix
}

// sourceSide is the store one table is read from, and the bucket that store
// is. It is the configured source store, unless the configuration says there
// is none of its own — a catalog that owns its tables' storage hands out the
// credentials for it with the table, and those are the only way in.
type sourceSide struct {
	store  Store
	bucket string
	scheme string
}

// prefix is what every location on this side begins with.
func (s *sourceSide) prefix() string { return s.scheme + "://" + s.bucket + "/" }

func (r *Replicator) sourceOf(ctx context.Context, namespace, table string) (*sourceSide, error) {
	if r.SrcStore != nil {
		return &sourceSide{store: r.SrcStore, bucket: r.Config.Source.Store.Bucket,
			scheme: r.Config.Source.Store.Scheme()}, nil
	}
	vending, ok := r.Source.(VendingCatalog)
	if !ok {
		return nil, fmt.Errorf("source.store.kind is %q, and this catalog vends no credentials of its own",
			r.Config.Source.Store.Kind)
	}
	vended, err := vending.Vend(ctx, namespace, table)
	if err != nil {
		return nil, err
	}
	if vended == nil || vended.Store == nil {
		return nil, fmt.Errorf("source.store.kind is %q, and the catalog handed over no credentials for %s.%s",
			r.Config.Source.Store.Kind, namespace, table)
	}
	return &sourceSide{store: vended.Store, bucket: vended.Bucket, scheme: vended.Scheme}, nil
}

// replica is one table's copy: where it goes, what reaches it, and how the
// source's locations become its own.
type replica struct {
	store  Store
	bucket string
	rw     iceberg.Rewrites
	meta   *iceberg.TableMetadata // nil when there is no replica yet
	isNew  bool
	// placed is a replica the target catalog made itself, which is then the
	// authority on where its files go and how they are named.
	placed bool
	// fieldIDs is the replica's id for each column, when its data files have
	// to carry them because nothing else can name their columns.
	fieldIDs map[string]int
	// stringColumns is which of the source's field ids hold strings, for a
	// replica whose catalog reads the manifests it is given and refuses a
	// string bound that is not valid UTF-8.
	stringColumns map[int]bool
	// rowLineage is set for a replica whose format version gives every row an
	// id — version 3 and above, which is what a catalog that will not take
	// delete files below it forces. The source's manifests were written
	// before row lineage existed, so the copy is what supplies it.
	rowLineage bool
	nextRowID  int64
	// manifestRowID remembers the row id each of the source's manifests was
	// given when the snapshot that added it was replayed, so a later
	// snapshot carrying the same manifest gives it the same one.
	manifestRowID map[string]int64
	// rowRanges is what each snapshot claims: where its rows begin and how
	// many it adds.
	rowRanges map[int64]RowRange
	// lastDataFile is a data file the replica has seen, for a snapshot whose
	// manifests are all deletes and which therefore names none of its own.
	lastDataFile string
	// formatVersion is the version this replica is written in: the target's
	// own when the target already exists, so that a replica never raises it,
	// and the source's when there is no replica yet. downgrading says the
	// source is above it and the fields only its version defines have to
	// come out of everything copied.
	formatVersion int
	downgrading   bool
}

// RowRange is the row ids one snapshot claims.
type RowRange struct {
	First int64
	Added int64
}

// idsFor is what names the columns of one file the replica is being given,
// or nil when the replica names them some other way and the file crosses
// untouched.
//
// A data file's columns are the table's, and so are an equality delete
// file's — it names the rows it closes by their values. A position delete
// file's are neither: it holds file_path and pos, whose ids the
// specification reserves and no table's schema carries.
func (rep *replica) idsFor(file iceberg.DataFile) map[string]int {
	if rep.fieldIDs == nil {
		return nil
	}
	if file.Content == 1 {
		return iceberg.PositionDeleteFieldIDs()
	}
	return rep.fieldIDs
}

// replicaOf resolves where this table's copy goes.
//
// Two shapes of target, and the catalog says which it is. A catalog that
// takes a table registered from a metadata file leaves the replicator to
// choose the directory, name the files under it and write the metadata: that
// is Glue, BigLake, Polaris, and it is unchanged. A catalog that places its
// own tables is asked to place this one, and then answers every question that
// follows — where the metadata goes, where the data goes, how to reach both,
// and whether the files have to carry field ids.
func (r *Replicator) replicaOf(ctx context.Context, from *sourceSide, namespace, table string, src *iceberg.TableMetadata) (*replica, error) {
	srcLoc := strings.TrimSuffix(src.Location, "/")
	if placing, ok := r.Target.(PlacingCatalog); ok {
		places, err := placing.Places(ctx)
		if err != nil {
			return nil, err
		}
		if places {
			p, created, err := placing.Place(ctx, namespace, table, src)
			if err != nil {
				return nil, err
			}
			return r.placedReplica(from, src, p, created)
		}
	}
	if r.Config.Target.Catalog.Location == "" {
		return nil, errors.New("target.catalog.location is required: where the target catalog keeps its tables")
	}
	rep := &replica{store: r.DstStore, bucket: r.Config.Target.Store.Bucket}
	if rep.store == nil {
		return nil, errors.New("target.store.kind is \"catalog\", and this catalog places no tables of its own to vend credentials for")
	}
	// The table's own location maps to where the target catalog keeps a
	// table of that name, and everything else in the bucket under the
	// target's prefix — so the reverse direction lands the other side's
	// files back on their own paths and copies only what is new.
	tableDir := r.Config.Target.Catalog.TableDir(namespace, table)
	rep.rw = iceberg.Rewrites{
		{From: srcLoc + "/", To: tableDir + "/"},
		{From: from.prefix(), To: r.dstPrefix()},
	}
	if err := rep.rw.Validate(); err != nil {
		return nil, err
	}
	meta, err := r.loadTarget(ctx, rep, namespace, table)
	if err != nil {
		return nil, err
	}
	rep.meta, rep.isNew = meta, meta == nil
	if rep.formatVersion, err = targetFormatVersion(src, meta); err != nil {
		return nil, fmt.Errorf("%s.%s: %w", namespace, table, err)
	}
	rep.downgrading = rep.formatVersion < src.FormatVersion
	return rep, nil
}

// placedReplica is the copy a catalog placed: its directories, its way in,
// and the rewrite that sends the source's files to them.
func (r *Replicator) placedReplica(from *sourceSide, srcMeta *iceberg.TableMetadata, p *Placement, created bool) (*replica, error) {
	srcLoc := strings.TrimSuffix(srcMeta.Location, "/")
	rep := &replica{store: p.Store, bucket: p.Bucket, meta: p.Meta, isNew: created, placed: true}
	if rep.store == nil {
		rep.store, rep.bucket = r.DstStore, r.Config.Target.Store.Bucket
	}
	if rep.store == nil {
		return nil, errors.New("the catalog placed the table and vended no credentials for its storage, and target.store names none")
	}
	// Two rules and no more. The source's metadata subtree becomes the
	// replica's, wherever the catalog put that; everything else the table
	// names — its data files, and the landed files outside its directory
	// that a manifest may point at — keeps its key beneath the replica's
	// data directory, which is unique by construction and lands the same
	// file in the same place on every pass.
	rep.rw = iceberg.Rewrites{
		{From: srcLoc + "/metadata/", To: p.MetadataDir + "/"},
		{From: from.prefix(), To: p.DataDir + "/"},
	}
	if err := rep.rw.Validate(); err != nil {
		return nil, err
	}
	// The manifests this replica is given are read by the catalog itself, and
	// a string bound left invalid by whoever wrote the source is refused
	// there rather than tolerated. Which columns are strings is the source's
	// answer, over every schema it has had, because a bound belongs to the
	// schema its file was written under.
	stringColumns, err := sourceStringColumns(srcMeta)
	if err != nil {
		return nil, err
	}
	rep.stringColumns = stringColumns
	// The catalog has already answered the version question — it either made
	// this table at the version the create request asked for or it has held
	// it since before this run — so what is left is to write in that version
	// and no other.
	version, err := targetFormatVersion(srcMeta, p.Meta)
	if err != nil {
		return nil, err
	}
	rep.formatVersion = version
	rep.downgrading = version < srcMeta.FormatVersion
	if rep.formatVersion >= deleteFilesFormatVersion {
		rep.rowLineage = true
		rep.manifestRowID = map[string]int64{}
		rep.rowRanges = map[int64]RowRange{}
		if p.Meta.NextRowID != nil {
			rep.nextRowID = *p.Meta.NextRowID
		}
	}
	if p.Meta.Properties[nameMappingProp] == "" {
		schema, err := p.Meta.SchemaByID(nil)
		if err != nil {
			return nil, err
		}
		if rep.fieldIDs, err = iceberg.FieldIDs(schema); err != nil {
			return nil, err
		}
	}
	return rep, nil
}

// loadTarget returns the replica's metadata, or nil when there is no
// replica yet. A Glue target holds only the pointer; the file is read from
// the target store.
func (r *Replicator) loadTarget(ctx context.Context, rep *replica, namespace, table string) (*iceberg.TableMetadata, error) {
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
		raw, rerr := rep.store.Get(ctx, key)
		if rerr != nil {
			return nil, fmt.Errorf("read the replica's metadata %s: %w", meta.Location, rerr)
		}
		return iceberg.ParseMetadata(raw)
	}
	return nil, err
}

// ReplicateTable brings one table's replica to the source's current
// snapshot: every snapshot the replica lacks, in order, then the catalog.
//
// A table whose metadata, manifest lists or manifests name an owned location
// that is unsafe is refused: it is skipped as SkipUnsafeLocation, never
// committed with that location, recorded in the state file, and not retried
// until its metadata pointer moves — the same metadata would be refused again.
func (r *Replicator) ReplicateTable(ctx context.Context, namespace, table, metadataLocation string) Outcome {
	out := r.replicateTable(ctx, namespace, table, metadataLocation)
	r.stateMu.Lock()
	defer r.stateMu.Unlock()
	if out.Err != nil && iceberg.IsUnsafeLocation(out.Err) {
		out.Skipped, out.Detail, out.Err = SkipUnsafeLocation, out.Err.Error(), nil
		if r.state.Refused == nil {
			r.state.Refused = map[string]Refusal{}
		}
		r.state.Refused[out.Table] = Refusal{Reason: SkipUnsafeLocation, MetadataLocation: metadataLocation,
			Detail: out.Detail, At: time.Now().UTC()}
		return out
	}
	if out.Err == nil {
		delete(r.state.Refused, out.Table)
	}
	return out
}

func (r *Replicator) replicateTable(ctx context.Context, namespace, table, metadataLocation string) Outcome {
	out := Outcome{Table: namespace + "." + table}
	src, err := r.sourceOf(ctx, namespace, table)
	if err != nil {
		out.Err = err
		return out
	}
	key, err := src.key(metadataLocation)
	if err != nil {
		out.Err = err
		return out
	}
	raw, err := src.store.Get(ctx, key)
	if err != nil {
		out.Err = fmt.Errorf("read %s: %w", metadataLocation, err)
		return out
	}
	// A metadata file may arrive compressed — every one Unity Catalog writes
	// is — and the copy has to be compressed the same way, because it keeps
	// the name it had and that name says so.
	compressed := iceberg.Gzipped(raw)
	plain, err := iceberg.PlainMetadata(raw)
	if err != nil {
		out.Err = err
		return out
	}
	meta, err := iceberg.ParseMetadata(plain)
	if err != nil {
		out.Err = err
		return out
	}
	tns := r.targetNamespace(namespace)
	rep, err := r.replicaOf(ctx, src, tns, table, meta)
	if err != nil {
		out.Err = err
		return out
	}
	// Every location the metadata file names is checked before anything is
	// copied, so a table refused for one of them lands nothing at all.
	if _, err := rep.rw.RewriteJSON(plain); err != nil {
		out.Err = err
		return out
	}
	have := map[int64]bool{}
	if rep.meta != nil {
		for _, s := range rep.meta.Snapshots {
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
		if err := r.replicateSnapshot(ctx, src, rep, s, &out); err != nil {
			out.Err = fmt.Errorf("snapshot %d: %w", s.ID, err)
			return out
		}
		out.SnapshotsApplied++
	}
	if !rep.isNew && len(pending) == 0 {
		r.remember(out.Table, meta.CurrentSnapshotID, metadataLocation)
		return out
	}
	if rep.placed {
		// The catalog wrote the replica's metadata when it made the table and
		// writes the next one when it takes these snapshots; a metadata file
		// of ours would name a table it does not own.
		if err := r.Target.(PlacingCatalog).CommitPlaced(ctx, tns, table, meta, pending, rep.rw, rep.rowRanges); err != nil {
			out.Err = fmt.Errorf("commit: %w", err)
			return out
		}
		out.Registered = rep.isNew
		r.remember(out.Table, meta.CurrentSnapshotID, metadataLocation)
		return out
	}
	// The metadata file itself, rewritten, beside the replica's data.
	dst, err := rep.key(metadataLocation)
	if err != nil {
		out.Err = err
		return out
	}
	if ok, _ := rep.store.Exists(ctx, dst); !ok {
		// The source's storage-location properties describe the source's
		// storage; the replica's files are where this run put them.
		rewritten, perr := rep.rw.RewriteJSON(plain)
		if perr != nil {
			out.Err = fmt.Errorf("write metadata: %w", perr)
			return out
		}
		body, perr := iceberg.WithoutProperties(rewritten, dataPathProp, metadataPathProp)
		if perr != nil {
			out.Err = fmt.Errorf("write metadata: %w", perr)
			return out
		}
		// The document says what version the table is, and a target that
		// already exists keeps its own: a Glue replica is moved on by
		// pointing at this very file, and one written at the source's
		// version would raise the table's on the swing.
		if body, perr = iceberg.AtFormatVersion(body, rep.formatVersion); perr != nil {
			out.Err = fmt.Errorf("write metadata: %w", perr)
			return out
		}
		if compressed {
			if body, err = iceberg.GzipMetadata(body); err != nil {
				out.Err = fmt.Errorf("write metadata: %w", err)
				return out
			}
		}
		if err := rep.store.Put(ctx, dst, body, "application/json"); err != nil {
			out.Err = fmt.Errorf("write metadata: %w", err)
			return out
		}
	}
	if rep.isNew {
		if err := r.Target.EnsureNamespace(ctx, tns); err != nil {
			out.Err = err
			return out
		}
	}
	tableDir := r.Config.Target.Catalog.TableDir(tns, table)
	target, err := rep.rw.Apply(metadataLocation)
	if err != nil {
		out.Err = err
		return out
	}
	if err := r.Target.Commit(ctx, tns, table, meta, pending, rep.rw, target, tableDir, rep.isNew); err != nil {
		out.Err = fmt.Errorf("commit: %w", err)
		return out
	}
	out.Registered = rep.isNew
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
		if refused, ok := r.state.Refused[name]; ok && refused.MetadataLocation == t.MetadataLocation {
			outcomes = append(outcomes, Outcome{Table: name, Skipped: refused.Reason, Detail: refused.Detail})
			continue // refused, and the metadata that was refused has not moved
		}
		started := time.Now()
		o := r.ReplicateTable(ctx, t.Namespace, t.Name, t.MetadataLocation)
		if o.Skipped != "" {
			r.Log.Printf("WARNING %s is not replicated: %s. The replica keeps its last good snapshot; "+
				"this is recorded as %s in the state file.", o.Table, o.Detail, o.Skipped)
		} else if o.Err != nil {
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
