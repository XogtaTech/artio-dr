package readiness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

var caughtUp = Stream{Phase: "LIVE", Role: "ACTIVE", CaughtUp: true}

// in is t0 plus d, as a waiver expiry.
func in(d time.Duration) *time.Time {
	at := t0.Add(d)
	return &at
}

func ledger(require Requirements) Dataset {
	return Dataset{Name: "ledger", Database: "finance", Tables: []string{"entries", "acct_*"}, Require: require}
}

func observe(tracker *Tracker, id int64, reason, eventType, table string) {
	tracker.Observe(Observation{EventID: id, EventType: eventType, Database: "finance", Table: table,
		At: t0.Add(time.Duration(id) * time.Second), Reason: reason})
}

func TestDatasetCoversItsTablesAndDatabaseLevelEvents(t *testing.T) {
	dataset := ledger(Requirements{})
	for _, c := range []struct {
		database, table string
		want            bool
	}{
		{"finance", "entries", true},
		{"FINANCE", "acct_eu", true},
		{"finance", "payroll", false},
		{"finance", "", true},  // a function or database change
		{"finance", "*", true}, // an overflow record
		{"", "", true},         // a catalog event
		{"sales", "entries", false},
	} {
		if got := dataset.Covers(c.database, c.table); got != c.want {
			t.Errorf("Covers(%q, %q) = %v, want %v", c.database, c.table, got, c.want)
		}
	}
}

func TestTrackerCountsEachEventOnceAcrossRetriesAndRestarts(t *testing.T) {
	store := &MemoryStore{}
	tracker := &Tracker{Datasets: []Dataset{ledger(Requirements{})}, Store: store}
	observe(tracker, 5, ReasonUnsupported, "CREATE_FUNCTION", "")
	observe(tracker, 5, ReasonUnsupported, "CREATE_FUNCTION", "") // the batch re-read
	observe(tracker, 6, ReasonUnsupported, "CREATE_FUNCTION", "")
	observe(tracker, 7, ReasonUnsupported, "CREATE_FUNCTION", "")
	observe(tracker, 8, ReasonUnsupported, "CREATE_FUNCTION", "")
	tracker.Observe(Observation{EventID: 9, EventType: "CREATE_FUNCTION", Database: "sales", Reason: ReasonUnsupported})
	if err := tracker.Flush(); err != nil {
		t.Fatal(err)
	}
	// The checkpoint failed after the flush; a new process reads 7..10.
	restarted := &Tracker{Datasets: tracker.Datasets, Store: store}
	for id := int64(7); id <= 10; id++ {
		observe(restarted, id, ReasonUnsupported, "CREATE_FUNCTION", "")
	}
	if err := restarted.Flush(); err != nil {
		t.Fatal(err)
	}
	state, err := LoadState(store)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Skipped.Unsupported) != 1 {
		t.Fatalf("records = %+v; an uncovered database must not be recorded", state.Skipped.Unsupported)
	}
	for _, record := range state.Skipped.Unsupported {
		if record.Count != 6 || record.FirstEventID != 5 || record.LastEventID != 10 {
			t.Fatalf("record = %+v, want 6 events 5..10", record)
		}
	}
}

type failingStore struct {
	MemoryStore
	fail bool
}

func (store *failingStore) UpdateDocument(name string, update func([]byte) ([]byte, error)) error {
	if store.fail {
		return errors.New("ZooKeeper unavailable")
	}
	return store.MemoryStore.UpdateDocument(name, update)
}

func TestTrackerKeepsRecordsWhenAFlushFails(t *testing.T) {
	store := &failingStore{fail: true}
	tracker := &Tracker{Datasets: []Dataset{ledger(Requirements{})}, Store: store}
	observe(tracker, 1, ReasonUnsupported, "ADD_FOREIGNKEY", "entries")
	if err := tracker.Flush(); err == nil {
		t.Fatal("a failed write must be reported so the checkpoint does not advance")
	}
	observe(tracker, 2, ReasonUnsupported, "ADD_FOREIGNKEY", "entries")
	store.fail = false
	if err := tracker.Flush(); err != nil {
		t.Fatal(err)
	}
	state, _ := LoadState(store)
	for _, record := range state.Skipped.Unsupported {
		if record.Count != 2 {
			t.Fatalf("record = %+v, want both events", record)
		}
	}
}

func TestTrackerFoldsOverflowIntoADatabaseRecordThatStillBlocks(t *testing.T) {
	store := &MemoryStore{}
	everything := Dataset{Name: "all", Database: "finance"}
	tracker := &Tracker{Datasets: []Dataset{everything, ledger(Requirements{})}, Store: store, MaxRecords: 2}
	observe(tracker, 1, ReasonUnsupported, "ADD_CHECKCONSTRAINT", "a")
	observe(tracker, 2, ReasonUnsupported, "ADD_CHECKCONSTRAINT", "b")
	if err := tracker.Flush(); err != nil {
		t.Fatal(err)
	}
	observe(tracker, 3, ReasonUnsupported, "ADD_CHECKCONSTRAINT", "c")
	if err := tracker.Flush(); err != nil {
		t.Fatal(err)
	}
	state, _ := LoadState(store)
	if record := state.Skipped.Unsupported["u|ADD_CHECKCONSTRAINT|finance|*"]; record == nil || record.Count != 1 {
		t.Fatalf("overflow record = %+v", state.Skipped.Unsupported)
	}
	// "c" is not one of ledger's tables, but folded it can no longer be told
	// apart, so it blocks every dataset on the database.
	report := evaluate([]Dataset{ledger(Requirements{})}, state, caughtUp, nil, t0)
	if report.Ready {
		t.Fatal("an overflow record must block conservatively")
	}
}

func TestExcludedTablesBlockUntilWaivedAndANewOneBlocksAgain(t *testing.T) {
	store := &MemoryStore{}
	dataset := ledger(Requirements{})
	tracker := &Tracker{Datasets: []Dataset{dataset}, Store: store}
	observe(tracker, 1, ReasonACID, "ALTER_TABLE", "entries")
	if err := tracker.Flush(); err != nil {
		t.Fatal(err)
	}
	state, _ := LoadState(store)
	report := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0)
	got, _ := report.Dataset("ledger")
	if got.Ready || got.Blockers[0].Condition != ConditionExcluded ||
		!strings.Contains(got.Blockers[0].Reason, "finance.entries (Hive ACID table)") {
		t.Fatalf("report = %+v", got)
	}
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionExcluded, By: "dba",
		Reason: "entries is rebuilt from the lake on DR", At: t0, ExpiresAt: in(72 * time.Hour),
		Items: []string{"finance.entries"}}); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); !got.Ready || len(got.Waived) != 1 {
		t.Fatalf("waived report = %+v", got)
	}
	observe(tracker, 2, ReasonOutOfScope, "CREATE_TABLE", "acct_us")
	if err := tracker.Flush(); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	got, _ = evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready || !strings.Contains(got.Blockers[0].Reason, "finance.acct_us (outside the replication filter)") {
		t.Fatalf("a newly excluded table must block again: %+v", got)
	}
}

func TestReplicationFilterThatExcludesTheDatasetIsReportedWithoutAnyEvent(t *testing.T) {
	// A filter written in filesystem terms excludes every metastore object.
	inScope := func(database, table string) bool { return strings.HasPrefix("/"+database, "/warehouse") }
	report := evaluate([]Dataset{ledger(Requirements{})}, State{}, caughtUp, inScope, t0)
	got, _ := report.Dataset("ledger")
	if got.Ready || got.Excluded[0].Object != "finance" || got.Excluded[0].Reason != "outside the replication filter" {
		t.Fatalf("report = %+v", got)
	}
}

func TestStaleRequirementsBlock(t *testing.T) {
	dataset := ledger(Requirements{Reconciliation: true, ReconciliationMaxAge: time.Hour,
		AuthorizationAttestation: true, AuthorizationMaxAge: 24 * time.Hour})
	state := State{
		Reconciliations: map[string]Reconciliation{"ledger": {Dataset: "ledger", At: t0, Passed: true}},
		Attestations:    map[string][]Attestation{"ledger": {{Dataset: "ledger", Status: AuthorizationRestored, By: "sec", Note: "n", At: t0}}},
	}
	if got, _ := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0.Add(30*time.Minute)).Dataset("ledger"); !got.Ready {
		t.Fatalf("fresh results should be ready: %+v", got.Blockers)
	}
	got, _ := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0.Add(48*time.Hour)).Dataset("ledger")
	if len(got.Blockers) != 2 || !strings.Contains(got.Blockers[0].Reason, "older than the required 1h0m0s") ||
		!strings.Contains(got.Blockers[1].Reason, "older than the required 24h0m0s") {
		t.Fatalf("stale results should block: %+v", got.Blockers)
	}
}

func TestFailedReconciliationBlocksEvenWhenNotRequired(t *testing.T) {
	state := State{Reconciliations: map[string]Reconciliation{"ledger": {Dataset: "ledger", At: t0,
		Error: "list DR tables: connection refused"}}}
	got, _ := evaluate([]Dataset{ledger(Requirements{})}, state, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready || !strings.Contains(got.Blockers[0].Reason, "connection refused") {
		t.Fatalf("report = %+v", got)
	}
}

func TestExpiredAndRevokedWaiversDoNotApply(t *testing.T) {
	store := &MemoryStore{}
	dataset := ledger(Requirements{AuthorizationAttestation: true})
	none := ""
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionAuthorization, By: "a",
		Reason: "r", At: t0, ExpiresAt: in(time.Hour), AttestationID: &none}); err != nil {
		t.Fatal(err)
	}
	revocable, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionAuthorization, By: "b",
		Reason: "r", At: t0, ExpiresAt: in(72 * time.Hour), AttestationID: &none})
	if err != nil {
		t.Fatal(err)
	}
	if err := RevokeWaiver(store, revocable.ID, "c", "policy import finished", t0); err != nil {
		t.Fatal(err)
	}
	if err := RevokeWaiver(store, revocable.ID, "c", "again", t0); err == nil {
		t.Fatal("a waiver must not be revoked twice")
	}
	state, _ := LoadState(store)
	if got, _ := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0.Add(time.Minute)).Dataset("ledger"); !got.Ready {
		t.Fatal("the unexpired waiver should apply")
	}
	got, _ := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0.Add(2*time.Hour)).Dataset("ledger")
	if got.Ready || len(got.Waivers) != 2 || got.Waivers[1].RevokedBy != "c" {
		t.Fatalf("expired and revoked waivers stay on record and do not apply: %+v", got)
	}
}

func TestWaiverNeedsWhoAndWhy(t *testing.T) {
	store := &MemoryStore{}
	for _, waiver := range []Waiver{
		{Dataset: "ledger", Condition: ConditionAuthorization, Reason: "r"},
		{Dataset: "ledger", Condition: ConditionAuthorization, By: "a"},
		{Dataset: "ledger", Condition: "everything", By: "a", Reason: "r"},
	} {
		if _, err := AddWaiver(store, waiver); err == nil {
			t.Errorf("waiver %+v was accepted", waiver)
		}
	}
}

func TestStreamNotCaughtUpIsNotReadyEvenWithReadyDatasets(t *testing.T) {
	report := evaluate([]Dataset{ledger(Requirements{})}, State{},
		Stream{Phase: "HDFS_LIVE", Detail: "phase is HDFS_LIVE"}, nil, t0)
	if report.Ready || !strings.Contains(report.Reasons[0], "not caught up: phase is HDFS_LIVE") {
		t.Fatalf("report = %+v", report)
	}
	if got, _ := report.Dataset("ledger"); !got.Ready {
		t.Fatal("dataset readiness is independent of the stream; the overall verdict needs both")
	}
}

// Reconciliation.

type table struct {
	partitions int64
	tableType  string
	location   string
	params     map[string]string
}

type metastore struct {
	tables map[string]table
	calls  int
}

func (m *metastore) TableNames(context.Context, string) ([]string, error) {
	var names []string
	for name := range m.tables {
		names = append(names, name)
	}
	return names, nil
}

func (m *metastore) Table(_ context.Context, _, name string) (TableInfo, error) {
	m.calls++
	t, ok := m.tables[name]
	if !ok {
		return TableInfo{}, nil
	}
	tableType := t.tableType
	if tableType == "" {
		tableType = "EXTERNAL_TABLE"
	}
	location := t.location
	if location == "" {
		location = "hdfs://nn:8020/warehouse/finance/" + name
	}
	return TableInfo{Exists: true, TableType: tableType, Location: location, Parameters: t.params}, nil
}

func (m *metastore) PartitionCount(_ context.Context, _, name string) (int64, error) {
	return m.tables[name].partitions, nil
}

type files map[string]int64

func (f files) FileCount(path string) (int64, error) {
	count, ok := f[path]
	if !ok {
		return 0, &fs.PathError{Op: "content summary", Path: path, Err: fs.ErrNotExist}
	}
	return count, nil
}

func TestReconcileComparesTablesPartitionsFilesAndIcebergSnapshots(t *testing.T) {
	primary := &metastore{tables: map[string]table{
		"entries":   {partitions: 3},
		"acct_eu":   {params: map[string]string{"table_type": "ICEBERG", "current-snapshot-id": "77"}},
		"acct_us":   {params: map[string]string{"transactional": "true"}},
		"acct_view": {tableType: "VIRTUAL_VIEW"},
		"acct_apac": {location: "s3a://bucket/acct_apac"},
		"acct_gone": {},
		"payroll":   {}, // not in the dataset
	}}
	dr := &metastore{tables: map[string]table{
		"entries":   {partitions: 2},
		"acct_eu":   {params: map[string]string{"table_type": "ICEBERG", "current-snapshot-id": "76"}},
		"acct_view": {tableType: "VIRTUAL_VIEW"},
		"acct_apac": {location: "s3a://bucket/acct_apac"},
		"acct_old":  {},
	}}
	primaryFiles := files{"/warehouse/finance/entries": 10, "/warehouse/finance/acct_eu": 4, "/warehouse/finance/acct_gone": 1}
	drFiles := files{"/warehouse/finance/entries": 9, "/warehouse/finance/acct_eu": 4}
	reconciler := Reconciler{Primary: primary, DR: dr, PrimaryFiles: primaryFiles, DRFiles: drFiles,
		Now: func() time.Time { return t0 }}
	result := reconciler.Reconcile(context.Background(), ledger(Requirements{}), "ops")
	if result.Passed || result.Error != "" || !result.At.Equal(t0) || result.By != "ops" {
		t.Fatalf("result = %+v", result)
	}
	got := map[string]bool{}
	for _, mismatch := range result.Mismatches {
		got[fmt.Sprintf("%s %s %s/%s", mismatch.Object, mismatch.Check, mismatch.Primary, mismatch.DR)] = true
	}
	for _, want := range []string{
		"finance.entries partitions 3/2",
		"finance.entries files 10/9",
		"finance.acct_eu icebergSnapshot 77/76",
		"finance.acct_gone table present/absent",
		"finance.acct_old table absent/present",
	} {
		if !got[want] {
			t.Errorf("missing mismatch %q in %v", want, got)
		}
	}
	if result.MismatchCount != 5 {
		t.Errorf("mismatch count = %d, want 5: %v", result.MismatchCount, got)
	}
	if len(result.Skipped) != 1 || result.Skipped[0] != (SkippedTable{Object: "finance.acct_us", Reason: ReasonACID}) {
		t.Errorf("skipped = %v", result.Skipped)
	}
	if result.Totals.SnapshotsCompared != 1 || result.Totals.FilesCompared != 2 ||
		!strings.Contains(strings.Join(result.Notes, ";"), "1 table(s) whose location is not on HDFS") {
		t.Errorf("totals = %+v, notes = %v", result.Totals, result.Notes)
	}
}

// settlingMetastore reports DR one partition short until the settle pass.
type settlingMetastore struct {
	metastore
	settled *bool
}

func (m *settlingMetastore) PartitionCount(ctx context.Context, database, name string) (int64, error) {
	count, _ := m.metastore.PartitionCount(ctx, database, name)
	if !*m.settled {
		count--
	}
	return count, nil
}

func TestReconcileRechecksMismatchesOnceAfterSettling(t *testing.T) {
	settled := false
	primary := &metastore{tables: map[string]table{"entries": {partitions: 3}}}
	dr := &settlingMetastore{metastore: metastore{tables: map[string]table{"entries": {partitions: 3}}}, settled: &settled}
	reconciler := Reconciler{Primary: primary, DR: dr, Settle: time.Second,
		Sleep: func(context.Context, time.Duration) { settled = true }}
	if result := reconciler.Reconcile(context.Background(), ledger(Requirements{}), "ops"); !result.Passed {
		t.Fatalf("a mismatch that settles is lag, not divergence: %+v", result)
	}
	if note := (Reconciler{Primary: primary, DR: primary}).Reconcile(context.Background(), ledger(Requirements{}), "ops").Notes; !strings.Contains(strings.Join(note, ";"), "file counts not compared") {
		t.Fatalf("missing file counters should be noted: %v", note)
	}
}

func TestReconcileSkipsTablesOutsideTheFilter(t *testing.T) {
	primary := &metastore{tables: map[string]table{"entries": {}, "acct_eu": {}}}
	dr := &metastore{tables: map[string]table{"entries": {}}}
	reconciler := Reconciler{Primary: primary, DR: dr,
		InScope: func(_, table string) bool { return table != "acct_eu" }}
	result := reconciler.Reconcile(context.Background(), ledger(Requirements{}), "ops")
	if !result.Passed || len(result.Skipped) != 1 || result.Skipped[0].Reason != ReasonOutOfScope {
		t.Fatalf("result = %+v", result)
	}
}

// evaluate is Evaluate with an inventory taken for each dataset that has
// none: the primary lists no tables beyond those the records name. Tests
// about the inventory itself call Evaluate.
func evaluate(datasets []Dataset, state State, stream Stream, inScope InScope, now time.Time) Report {
	inventories := map[string]Inventory{}
	for name, inventory := range state.Inventories {
		inventories[name] = inventory
	}
	for _, dataset := range datasets {
		if _, ok := inventories[dataset.Name]; !ok {
			inventories[dataset.Name] = Inventory{At: now}
		}
	}
	state.Inventories = inventories
	return Evaluate(datasets, state, stream, inScope, now)
}
