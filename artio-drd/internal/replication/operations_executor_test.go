package replication

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// ── bounded copy pool: ordering and concurrency ────────────────────────────

type trackingSink struct {
	mu          sync.Mutex
	applied     []string
	inflight    int
	maxInflight int
	failOn      string
}

func (sink *trackingSink) Apply(ctx context.Context, operation Operation) error {
	sink.mu.Lock()
	sink.inflight++
	if sink.inflight > sink.maxInflight {
		sink.maxInflight = sink.inflight
	}
	sink.mu.Unlock()

	defer func() {
		sink.mu.Lock()
		sink.inflight--
		sink.mu.Unlock()
	}()

	if sink.failOn != "" && string(operation.Kind)+" "+operation.SourcePath == sink.failOn {
		return errors.New("injected failure")
	}
	// Long enough that a real pool overlaps workers; short enough to keep the
	// suite fast.
	time.Sleep(3 * time.Millisecond)
	sink.mu.Lock()
	sink.applied = append(sink.applied, string(operation.Kind)+" "+operation.SourcePath)
	sink.mu.Unlock()
	return nil
}

func (sink *trackingSink) order() []string {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return append([]string(nil), sink.applied...)
}

func (sink *trackingSink) peak() int {
	sink.mu.Lock()
	defer sink.mu.Unlock()
	return sink.maxInflight
}

func TestExecutorKeepsSamePathOrderUnderConcurrency(t *testing.T) {
	handler := OperationHandler{Sink: &trackingSink{}, Concurrency: 8}
	err := handler.Execute(context.Background(), []Operation{
		{TxID: 1, Kind: OperationCopy, SourcePath: "/data/file"},
		{TxID: 2, Kind: OperationSetAttrs, SourcePath: "/data/file"},
		{TxID: 3, Kind: OperationDelete, SourcePath: "/data/file"},
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	got := handler.Sink.(*trackingSink).order()
	want := []string{"COPY /data/file", "SET_ATTRS /data/file", "DELETE /data/file"}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("order = %v, want %v", got, want)
		}
	}
}

func TestExecutorRunsIndependentPathsConcurrently(t *testing.T) {
	var operations []Operation
	for i := 0; i < 12; i++ {
		operations = append(operations,
			Operation{TxID: int64(i), Kind: OperationCopy, SourcePath: fmt.Sprintf("/p/%d", i)})
	}
	handler := OperationHandler{Sink: &trackingSink{}, Concurrency: 4}
	if err := handler.Execute(context.Background(), operations); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if peak := handler.Sink.(*trackingSink).peak(); peak < 2 {
		t.Fatalf("peak inflight = %d, want > 1 — the pool is not concurrent", peak)
	}
	if len(handler.Sink.(*trackingSink).order()) != 12 {
		t.Fatal("not all operations were applied")
	}
}

func TestExecutorSerialisesByDefault(t *testing.T) {
	var operations []Operation
	for i := 0; i < 6; i++ {
		operations = append(operations,
			Operation{TxID: int64(i), Kind: OperationCopy, SourcePath: fmt.Sprintf("/q/%d", i)})
	}
	handler := OperationHandler{Sink: &trackingSink{}}
	if err := handler.Execute(context.Background(), operations); err != nil {
		t.Fatalf("execute: %v", err)
	}
	if peak := handler.Sink.(*trackingSink).peak(); peak != 1 {
		t.Fatalf("peak inflight = %d, want 1 without Concurrency set", peak)
	}
}

func TestExecutorTreatsSubtreeSyncAsBarrier(t *testing.T) {
	handler := OperationHandler{Sink: &trackingSink{}, Concurrency: 8}
	err := handler.Execute(context.Background(), []Operation{
		{TxID: 1, Kind: OperationCopy, SourcePath: "/a/one"},
		{TxID: 2, Kind: OperationCopy, SourcePath: "/b/two"},
		{TxID: 3, Kind: OperationSubtreeSync, SourcePath: "/moved-in"},
		{TxID: 4, Kind: OperationCopy, SourcePath: "/c/three"},
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	order := handler.Sink.(*trackingSink).order()
	subtreeIndex := indexOf(order, "SUBTREE_SYNC /moved-in")
	if subtreeIndex < 0 {
		t.Fatalf("subtree sync missing from %v", order)
	}
	for _, before := range []string{"COPY /a/one", "COPY /b/two"} {
		if indexOf(order, before) >= subtreeIndex {
			t.Fatalf("%s ran after the subtree barrier: %v", before, order)
		}
	}
	if indexOf(order, "COPY /c/three") <= subtreeIndex {
		t.Fatalf("post-barrier COPY ran before SUBTREE_SYNC finished: %v", order)
	}
}

func TestExecutorRenameOrdersAgainstBothPaths(t *testing.T) {
	handler := OperationHandler{Sink: &trackingSink{}, Concurrency: 8}
	if err := handler.Execute(context.Background(), []Operation{
		{TxID: 1, Kind: OperationCopy, SourcePath: "/old"},
		{TxID: 2, Kind: OperationCopy, SourcePath: "/unrelated"},
		{TxID: 3, Kind: OperationRename, SourcePath: "/old", DestPath: "/new"},
		{TxID: 4, Kind: OperationDelete, SourcePath: "/new"},
	}); err != nil {
		t.Fatalf("execute: %v", err)
	}
	order := handler.Sink.(*trackingSink).order()
	if indexOf(order, "RENAME /old") > indexOf(order, "DELETE /new") {
		t.Fatalf("rename did not precede the delete of its destination: %v", order)
	}
}

func TestExecutorStopsOnErrorAndReportsIt(t *testing.T) {
	sink := &trackingSink{failOn: "COPY /bad"}
	handler := OperationHandler{Sink: sink, Concurrency: 4}
	err := handler.Execute(context.Background(), []Operation{
		{TxID: 1, Kind: OperationCopy, SourcePath: "/good-1"},
		{TxID: 2, Kind: OperationCopy, SourcePath: "/bad"},
	})
	if err == nil || !strings.Contains(err.Error(), "apply COPY for txid 2") ||
		!strings.Contains(err.Error(), "injected failure") {
		t.Fatalf("expected a wrapped injected failure, got %v", err)
	}
}

// ── WORM journal local spool ───────────────────────────────────────────────

func TestWORMJournalFlushesThroughSpoolFile(t *testing.T) {
	fake := newFakeS3(t)
	spoolDir := t.TempDir()
	sink := &ObjectSink{
		Store:         fake.client(t),
		WORM:          true,
		JournalPrefix: "_journal",
		JournalKey:    testJournalKey,
		SpoolPath:     filepath.Join(spoolDir, "cold.jsonl"),
	}
	ctx := context.Background()

	if err := sink.Apply(ctx, Operation{TxID: 5, Kind: OperationDelete, SourcePath: "/w/gone.dat"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if err := sink.Apply(ctx, Operation{TxID: 6, Kind: OperationMkdir, DestPath: "/w/newdir"}); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	key, err := sink.FlushJournal(ctx)
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	if key == "" || !strings.HasPrefix(key, "_journal/") {
		t.Fatalf("journal key = %q, want under _journal/", key)
	}
	body, ok := fake.get(key)
	if !ok {
		t.Fatalf("journal object %s missing", key)
	}
	if entries, err := VerifyJournal(path.Base(key), []byte(body), testJournalKey); err != nil || entries != 2 {
		t.Fatalf("journal holds %d verified entries (%v), want 2: %s", entries, err, body)
	}
	// The spool rotated away on success.
	if _, err := os.Stat(sink.SpoolPath); !os.IsNotExist(err) {
		t.Fatalf("spool file survived a successful flush (stat err = %v)", err)
	}
	// And the next flush has nothing to write.
	next, err := sink.FlushJournal(ctx)
	if err != nil || next != "" {
		t.Fatalf("second flush = (%q, %v), want empty", next, err)
	}
}

func TestWORMJournalSpoolSurvivesFailedUpload(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store:         newFailingPutStore(fake.client(t)),
		WORM:          true,
		JournalPrefix: "_journal",
		JournalKey:    testJournalKey,
		SpoolPath:     filepath.Join(t.TempDir(), "cold.jsonl"),
	}
	ctx := context.Background()

	if err := sink.Apply(ctx, Operation{TxID: 5, Kind: OperationDelete, SourcePath: "/w/gone.dat"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := sink.FlushJournal(ctx); err == nil {
		t.Fatal("expected the upload failure to surface")
	}
	// The spool must still be there, and the entry must still flush once the
	// store recovers.
	if _, err := os.Stat(sink.SpoolPath); err != nil {
		t.Fatalf("spool file lost across a failed upload: %v", err)
	}
	sink.Store = fake.client(t)
	key, err := sink.FlushJournal(ctx)
	if err != nil || key == "" {
		t.Fatalf("retry flush = (%q, %v)", key, err)
	}
	body, ok := fake.get(key)
	if !ok || strings.Count(body, `"op":"DELETE"`) != 1 {
		t.Fatalf("recovered journal wrong: %q present=%v", body, ok)
	}
}

type failingPutStore struct {
	ObjectStore
}

func (store failingPutStore) Put(context.Context, string, []byte, string) error {
	return errors.New("store is down")
}

func newFailingPutStore(wrapped ObjectStore) failingPutStore {
	return failingPutStore{ObjectStore: wrapped}
}

// ── helpers ─────────────────────────────────────────────────────────────────

func indexOf(values []string, want string) int {
	for i, v := range values {
		if v == want {
			return i
		}
	}
	return -1
}
