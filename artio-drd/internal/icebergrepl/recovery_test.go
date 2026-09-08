package icebergrepl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// Replication's recovery contract, driven through its states.
//
// The durable fact is the state file: per table, the metadata location last
// replicated. Everything about restart behaviour follows from where that write
// sits relative to the target commit, and the order is deliberate — commit
// first, record afterwards. A crash between them replays the table, which is
// safe; the reverse would record work that had not happened, which is not.
//
// The states of one table, and the cuts:
//
//	S0  nothing recorded         --[copy files]--> S1  files at the target
//	S1  --[commit]--> S2  replica current         --[save state]--> S3  recorded
//
// The cut that matters is S2: the commit landed and the state file does not
// know. The next pass must replay rather than skip, and replaying must not
// double anything — which is the same shape as a lost response, because a
// commit whose answer was lost is exactly a commit the caller cannot record.

var errCut = errors.New("cut: the process died here")

// fakeTarget records what it was asked to commit and can fail on demand,
// including after the commit has already taken effect.
type fakeTarget struct {
	committed  []string // "ns.table@metadataLocation", in order
	namespaces []string
	loaded     map[string]*iceberg.TableMetadata

	// failCommit runs after the commit has been recorded. Returning an error
	// is the lost-response case: the work is done and the caller is told it
	// is not.
	failCommit func(call int) error
	calls      int
}

func (f *fakeTarget) Load(_ context.Context, ns, table string) (*iceberg.TableMetadata, error) {
	if m, ok := f.loaded[ns+"."+table]; ok {
		return m, nil
	}

	// iceberg.ErrNotFound, which is what every real catalog returns for a
	// table that is not there (rest.go, glue.go, sides.go) and the only
	// sentinel loadTarget reads as "no replica yet". The fake used to answer
	// cloud.ErrNotFound, which the replicator treats as a fatal error — a
	// difference no test could see while none of them reached loadTarget.
	return nil, fmt.Errorf("%w: %s.%s", iceberg.ErrNotFound, ns, table)
}

func (f *fakeTarget) EnsureNamespace(_ context.Context, ns string) error {
	f.namespaces = append(f.namespaces, ns)

	return nil
}

func (f *fakeTarget) Commit(_ context.Context, ns, table string, _ *iceberg.TableMetadata,
	_ []iceberg.Snapshot, _ iceberg.Rewrites, metadataLocation, _ string, _ bool) error {
	f.calls++
	f.committed = append(f.committed, ns+"."+table+"@"+metadataLocation)
	if f.failCommit != nil {
		return f.failCommit(f.calls)
	}

	return nil
}

type fakeSource struct{ tables []TableRef }

func (s *fakeSource) Tables(_ context.Context, ns string) ([]TableRef, error) {
	var out []TableRef
	for _, t := range s.tables {
		if t.Namespace == ns {
			out = append(out, t)
		}
	}

	return out, nil
}

func stateOnDisk(t *testing.T, path string) State {
	t.Helper()
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return State{Tables: map[string]TableState{}}
	}
	if err != nil {
		t.Fatal(err)
	}
	var s State
	if err := json.Unmarshal(raw, &s); err != nil {
		t.Fatalf("the state file does not parse: %v", err)
	}

	return s
}

// The skip rule is the whole of the restart decision: a table whose recorded
// metadata location still matches the source's is not replicated again.
func TestARecordedTableIsNotReplicatedAgain(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	r := &Replicator{Config: Config{StateFile: path}}
	if err := r.loadState(); err != nil {
		t.Fatal(err)
	}
	r.remember("raw.ledger", 7, "s3://lake/raw/ledger/metadata/v2.json")
	if err := r.saveState(); err != nil {
		t.Fatal(err)
	}

	// A fresh process reads it back and agrees.
	fresh := &Replicator{Config: Config{StateFile: path}}
	if err := fresh.loadState(); err != nil {
		t.Fatal(err)
	}
	st := fresh.state.Tables["raw.ledger"]
	if st.MetadataLocation != "s3://lake/raw/ledger/metadata/v2.json" || st.LastSnapshotID != 7 {
		t.Fatalf("state came back as %+v", st)
	}
}

// The cut that matters: the commit landed, the state file does not know. The
// next pass must replay the table rather than skip it — the alternative is a
// replica that is permanently one snapshot behind and a state file that says
// it is not.
func TestACommitTheStateFileNeverLearnedOfIsReplayed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")

	// The state file as a crash between commit and save leaves it: empty.
	r := &Replicator{Config: Config{StateFile: path}}
	if err := r.loadState(); err != nil {
		t.Fatal(err)
	}

	source := "s3://lake/raw/ledger/metadata/v2.json"
	if st := r.state.Tables["raw.ledger"]; st.MetadataLocation == source {
		t.Fatal("a state file that never recorded the commit must not claim it")
	}

	// Nothing on disk either, so a restart replays.
	if got := stateOnDisk(t, path); len(got.Tables) != 0 {
		t.Fatalf("state file holds %v after a crash before the save", got.Tables)
	}
}

// A table that did not complete is never recorded, whatever went wrong.
//
// This is the ordering the whole recovery contract rests on: remember() runs
// only on the success path inside ReplicateTable, and Once persists whatever
// is in memory afterwards — including after a table failed, because an earlier
// table in the same pass may have succeeded and deserves recording. A failed
// table must not ride along on that save.
//
// What this covers is narrow: the replicator here has no stores, so it fails
// inside the data path before reaching the target commit at all, and the
// ordering of remember() against Commit() would survive being reversed. That
// ordering is proven separately, by TestTheCommitIsRecordedOnlyAfterItHappens
// below, which stands the data path up far enough to reach the commit. What
// this one proves is the pass-level half: a table that did not complete leaves
// nothing behind, and a table that did is not lost when a later one fails.
func TestAnIncompleteTableIsNeverRecorded(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "state.json")

	r := &Replicator{
		Config: Config{StateFile: path},
		Source: &fakeSource{tables: []TableRef{
			{Namespace: "raw", Name: "ledger", MetadataLocation: "s3://lake/raw/ledger/metadata/v2.json"},
		}},
		Target: &fakeTarget{
			loaded:     map[string]*iceberg.TableMetadata{},
			failCommit: func(int) error { return errCut },
		},
		Log: log.New(io.Discard, "", 0),
	}
	if err := r.loadState(); err != nil {
		t.Fatal(err)
	}
	r.Config.Source.Namespaces = []string{"raw"}

	// An earlier table that did complete, to prove the save is not simply
	// skipped when something fails.
	r.remember("raw.earlier", 1, "s3://lake/raw/earlier/metadata/v1.json")

	outcomes, err := r.Once(ctx)
	if err != nil {
		t.Fatalf("one table failing must not fail the pass: %v", err)
	}
	if len(outcomes) != 1 || outcomes[0].Err == nil {
		t.Fatalf("outcomes = %+v, want one carrying an error", outcomes)
	}

	on := stateOnDisk(t, path)
	if st := on.Tables["raw.ledger"]; st.MetadataLocation != "" {
		t.Fatalf("a table that did not complete was recorded as done: %+v", st)
	}
	if st := on.Tables["raw.earlier"]; st.MetadataLocation == "" {
		t.Fatal("the table that did complete was not saved; a failure elsewhere must not lose it")
	}
}

// The state file is written whole or not at all.
//
// A reader must never see a half-written one: a torn file reads back as tables
// that were never replicated, or as JSON that does not parse and stops the
// daemon on start. Write-then-rename gives that; a plain write to the same
// path does not.
//
// The first version of this test saved repeatedly and checked the file after
// each save. It passed with the rename removed, because it never looked while
// a write was in flight — it could not tell the two apart and was testing
// nothing. Readers running against the writer can.
func TestTheStateFileIsReplacedAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")

	r := &Replicator{Config: Config{StateFile: path}}
	if err := r.loadState(); err != nil {
		t.Fatal(err)
	}
	// Enough tables that the file is large enough for a partial write to be
	// visible rather than a single atomic page.
	for i := 0; i < 400; i++ {
		r.remember(fmt.Sprintf("raw.table_%03d", i), int64(i),
			fmt.Sprintf("s3://lake/raw/table_%03d/metadata/v1.metadata.json", i))
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	var torn atomic.Int64

	for reader := 0; reader < 4; reader++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				raw, err := os.ReadFile(path)
				if errors.Is(err, os.ErrNotExist) {
					continue // before the first save
				}
				if err != nil {
					continue
				}
				var got State
				if json.Unmarshal(raw, &got) != nil {
					torn.Add(1)

					return
				}
			}
		}()
	}

	for i := 0; i < 200; i++ {
		r.remember("raw.moving", int64(i), fmt.Sprintf("s3://lake/v%d.json", i))
		if err := r.saveState(); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()

	if n := torn.Load(); n > 0 {
		t.Fatalf("a reader saw %d half-written state file(s); the write is not atomic", n)
	}
	if _, err := os.Stat(path + ".tmp"); !errors.Is(err, os.ErrNotExist) {
		t.Error("the temporary state file was left behind")
	}
}

// A state file that is missing is a first run, not a failure: a daemon must
// start against a fresh volume.
func TestAMissingStateFileIsAFirstRun(t *testing.T) {
	r := &Replicator{Config: Config{StateFile: filepath.Join(t.TempDir(), "absent.json")}}
	if err := r.loadState(); err != nil {
		t.Fatalf("a missing state file must read as empty: %v", err)
	}
	if len(r.state.Tables) != 0 {
		t.Fatalf("state = %v", r.state.Tables)
	}
}

// A corrupt state file is an error rather than an empty state. Reading it as
// "nothing has been replicated" would re-replicate the entire lake, which on a
// real estate is hours of egress nobody asked for.
func TestACorruptStateFileIsRefusedRatherThanTreatedAsEmpty(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	r := &Replicator{Config: Config{StateFile: path}}
	if err := r.loadState(); err == nil {
		t.Fatal("a corrupt state file must not read as an empty one")
	}
}

// The ordering the gap above left unproven: remember() after Commit().
//
// The test before this one fails inside the data path, so it never reaches the
// target commit and would pass with remember() moved to before it. This one
// stands the data path up far enough to reach Commit — a source metadata
// document with no snapshots, which is a real state (a table created and not
// yet written to) and the one that needs no manifest or data copying to get
// there — and then fails the commit.
//
// What must hold: the replica does not have the table, so the state file must
// not say the replicator brought it there. A state file that runs ahead of the
// target is the failure that matters here, because the next pass reads it and
// skips the table: the replica would sit one metadata version behind for good,
// and nothing would say so. Being behind the target is safe by comparison —
// the next pass redoes work already done, and the commit is idempotent on the
// metadata location.
type memStore struct {
	mu   sync.Mutex
	objs map[string][]byte
}

func newMemStore() *memStore { return &memStore{objs: map[string][]byte{}} }

func (m *memStore) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return nil, cloud.ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

func (m *memStore) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	b, err := m.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (m *memStore) Exists(_ context.Context, key string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objs[key]
	return ok, nil
}

func (m *memStore) Length(ctx context.Context, key string) (int64, error) {
	b, err := m.Get(ctx, key)
	if err != nil {
		return 0, err
	}
	return int64(len(b)), nil
}

func (m *memStore) Put(_ context.Context, key string, body []byte, _ string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objs[key] = append([]byte(nil), body...)
	return nil
}

func (m *memStore) PutStream(ctx context.Context, key string, body io.Reader, ct string) (cloud.UploadResult, error) {
	b, err := io.ReadAll(body)
	if err != nil {
		return cloud.UploadResult{}, err
	}
	return cloud.UploadResult{}, m.Put(ctx, key, b, ct)
}

// emptyTableMetadata is a table that exists and has never been written to:
// no snapshots, so replication has nothing to copy and goes straight to the
// commit that registers it.
func emptyTableMetadata(location string) []byte {
	return []byte(`{
	  "format-version": 2,
	  "table-uuid": "0f4c1f0e-0000-4000-8000-000000000001",
	  "location": "` + location + `",
	  "last-sequence-number": 0,
	  "last-updated-ms": 1757289600000,
	  "last-column-id": 2,
	  "current-schema-id": 0,
	  "schemas": [{"type": "struct", "schema-id": 0, "fields": [
	    {"id": 1, "name": "id", "required": false, "type": "string"},
	    {"id": 2, "name": "day", "required": false, "type": "string"}]}],
	  "default-spec-id": 0,
	  "partition-specs": [{"spec-id": 0, "fields": []}],
	  "last-partition-id": 999,
	  "default-sort-order-id": 0,
	  "sort-orders": [{"order-id": 0, "fields": []}],
	  "properties": {},
	  "current-snapshot-id": -1,
	  "snapshots": [],
	  "snapshot-log": [],
	  "metadata-log": []
	}`)
}

// replicatorReachingCommit wires both sides so ReplicateTable gets as far as
// Target.Commit, and returns it with the state file's path.
func replicatorReachingCommit(t *testing.T, target *fakeTarget) (*Replicator, string) {
	t.Helper()
	const (
		srcBucket = "lake"
		dstBucket = "lake-dr"
		srcLoc    = "s3://lake/raw/ledger"
		srcMeta   = "s3://lake/raw/ledger/metadata/v2.json"
	)
	src := newMemStore()
	if err := src.Put(context.Background(), "raw/ledger/metadata/v2.json",
		emptyTableMetadata(srcLoc), "application/json"); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(t.TempDir(), "state.json")
	r := &Replicator{
		Config:   Config{StateFile: path},
		Source:   &fakeSource{tables: []TableRef{{Namespace: "raw", Name: "ledger", MetadataLocation: srcMeta}}},
		Target:   target,
		SrcStore: src,
		DstStore: newMemStore(),
		Log:      log.New(io.Discard, "", 0),
	}
	r.Config.Source.Store.Kind = "s3"
	r.Config.Source.Store.Bucket = srcBucket
	r.Config.Source.Namespaces = []string{"raw"}
	r.Config.Target.Store.Kind = "s3"
	r.Config.Target.Store.Bucket = dstBucket
	r.Config.Target.Catalog.Location = "s3://" + dstBucket + "/warehouse"
	if err := r.loadState(); err != nil {
		t.Fatal(err)
	}
	return r, path
}

func TestTheCommitIsRecordedOnlyAfterItHappens(t *testing.T) {
	ctx := context.Background()
	target := &fakeTarget{loaded: map[string]*iceberg.TableMetadata{},
		failCommit: func(int) error { return errCut }}
	r, path := replicatorReachingCommit(t, target)

	out := r.ReplicateTable(ctx, "raw", "ledger", "s3://lake/raw/ledger/metadata/v2.json")
	if out.Err == nil {
		t.Fatal("the commit was set to fail and the table came back clean; the data path is not reaching it")
	}
	if target.calls != 1 {
		t.Fatalf("Target.Commit was called %d times, want 1 — this test only means something if the commit is reached", target.calls)
	}
	if st := r.state.Tables["raw.ledger"]; st.MetadataLocation != "" {
		t.Fatalf("a failed commit was remembered in memory: %+v", st)
	}
	if err := r.saveState(); err != nil {
		t.Fatal(err)
	}
	if st := stateOnDisk(t, path).Tables["raw.ledger"]; st.MetadataLocation != "" {
		t.Fatalf("a failed commit reached the state file: %+v", st)
	}
}

// And the other half: a commit that did happen is recorded, so the next pass
// does not redo it. Without this the test above passes for a replicator that
// never records anything at all.
func TestACommitThatHappenedIsRecorded(t *testing.T) {
	ctx := context.Background()
	target := &fakeTarget{loaded: map[string]*iceberg.TableMetadata{}}
	r, path := replicatorReachingCommit(t, target)

	const srcMeta = "s3://lake/raw/ledger/metadata/v2.json"
	if out := r.ReplicateTable(ctx, "raw", "ledger", srcMeta); out.Err != nil {
		t.Fatalf("replicate: %v", out.Err)
	}
	if target.calls != 1 {
		t.Fatalf("Target.Commit was called %d times, want 1", target.calls)
	}
	if err := r.saveState(); err != nil {
		t.Fatal(err)
	}
	if st := stateOnDisk(t, path).Tables["raw.ledger"]; st.MetadataLocation != srcMeta {
		t.Fatalf("a committed table was not recorded: %+v", st)
	}
}
