package main

import (
	"bytes"
	"context"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/admin"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
	"github.com/xogtatech/artio-dr/artio-drd/internal/readiness"
	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

// These tests are the acceptance criteria for per-dataset recovery
// readiness: a standby whose stream is caught up can still be "not ready for
// this dataset", with an actionable reason, and becomes ready when the
// requirements are met or explicitly waived. Events go through the real
// metadata sink and poller; the verdict is read through the admin endpoint
// and the `readiness check` gate, as an operator would.

type pagedSource struct{ notifications []hmsstream.Notification }

func (source pagedSource) GetNextNotifications(_ context.Context, after int64, _ int) ([]hmsstream.Notification, error) {
	var out []hmsstream.Notification
	for _, notification := range source.notifications {
		if notification.EventID > after {
			out = append(out, notification)
		}
	}
	return out, nil
}

type activeState struct {
	mu         sync.Mutex
	watermarks zkstate.Watermarks
	written    chan int64
}

func (state *activeState) Connected() bool { return true }
func (state *activeState) Role() string    { return "ACTIVE" }
func (state *activeState) ReadWatermarks() (zkstate.Watermarks, error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.watermarks, nil
}
func (state *activeState) UpdateHMSWatermark(eventID int64, at time.Time) error {
	state.mu.Lock()
	state.watermarks = state.watermarks.WithHMS(eventID, at)
	state.mu.Unlock()
	state.written <- eventID
	return nil
}

// tableOnlyReplayer is the Go tier's shape: it replays table DDL and nothing
// else.
type tableOnlyReplayer struct{}

func (tableOnlyReplayer) Supports(eventType hmsstream.EventType) bool {
	return eventType == hmsstream.EventCreateTable || eventType == hmsstream.EventAddPartition
}
func (tableOnlyReplayer) Apply(context.Context, hmsstream.ReplayRequest) error { return nil }

// harness is one DR daemon's readiness surface over an in-memory store.
type harness struct {
	t       *testing.T
	store   *readiness.MemoryStore
	dr      daemonconfig.DRConfig
	tracker *readiness.Tracker
	service *readiness.Service
	state   *activeState
	events  []hmsstream.Notification
	url     string
	// primary is the primary metastore the readiness inventory lists.
	primary fakeMetastore
}

func newHarness(t *testing.T, require daemonconfig.DatasetRequirements) *harness {
	t.Helper()
	dr := daemonconfig.DRConfig{Readiness: daemonconfig.ReadinessConfig{Datasets: []daemonconfig.DatasetConfig{
		{Name: "ledger", Database: "finance", Require: require},
	}}}
	store := &readiness.MemoryStore{}
	datasets := readinessDatasets(dr.Readiness)
	h := &harness{t: t, store: store, dr: dr,
		tracker: &readiness.Tracker{Datasets: datasets, Store: store},
		state:   &activeState{written: make(chan int64, 16)},
	}
	h.primary = fakeMetastore{tables: map[string]int64{}, acid: map[string]bool{}}
	h.service = &readiness.Service{Datasets: datasets, Store: store, Primary: h.primary, Stream: func() readiness.Stream {
		marks, _ := h.state.ReadWatermarks()
		// Caught up in every sense the stream can be: live, active, no lag.
		return readiness.Stream{Phase: "LIVE", Role: "ACTIVE", CaughtUp: true, HMSEventID: marks.LastHMSEventID}
	}}
	server, err := admin.Start("127.0.0.1:0", readinessProvider{h.service})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close() })
	h.url = "http://" + server.Address() + "/admin/readiness"
	return h
}

type readinessProvider struct{ service *readiness.Service }

func (readinessProvider) Health() admin.Health {
	return admin.Health{HARole: "ACTIVE", Phase: "LIVE", ZKConnected: true}
}
func (readinessProvider) Watermarks() (admin.Watermarks, error) {
	return admin.Watermarks{}, nil
}
func (provider readinessProvider) Readiness() (any, bool, error) {
	report, err := provider.service.Report()
	return report, report.Ready, err
}

// replicate streams notifications through the real sink and poller until the
// watermark has passed the last of them.
func (h *harness) replicate(eventType, table string) {
	h.t.Helper()
	id := int64(len(h.events) + 1)
	h.events = append(h.events, hmsstream.Notification{EventID: id, EventType: eventType, Database: "finance",
		Table: table, EventTime: time.Date(2026, 12, 1, 9, 0, int(id), 0, time.UTC), MessageBody: "{}"})
	h.replicateExisting(id)
}

// check runs the promotion gate against the admin endpoint.
func (h *harness) check(datasets ...string) (int, string) {
	h.t.Helper()
	args := []string{"--readiness-url", h.url}
	for _, dataset := range datasets {
		args = append(args, "--dataset", dataset)
	}
	var out bytes.Buffer
	code := runReadinessCheck(args, &out)
	return code, out.String()
}

func (h *harness) expectNotReady(condition string) string {
	h.t.Helper()
	code, out := h.check()
	if code != 1 || !strings.Contains(out, "blocked ["+condition+"]") || !strings.Contains(out, "action: ") {
		h.t.Fatalf("want NOT READY blocked on %s with an action, got exit %d:\n%s", condition, code, out)
	}
	if !strings.Contains(out, "stream: LIVE, caught up") {
		h.t.Fatalf("the stream should read as caught up:\n%s", out)
	}
	return out
}

func (h *harness) expectReady() string {
	h.t.Helper()
	code, out := h.check()
	if code != 0 || !strings.HasSuffix(strings.TrimSpace(out), "READY") || strings.Contains(out, "NOT READY") {
		h.t.Fatalf("want READY, got exit %d:\n%s", code, out)
	}
	return out
}

func (h *harness) attest(args ...string) int {
	return runReadinessAttest(h.dr, h.store, args, io.Discard)
}

func (h *harness) waive(args ...string) int {
	return runReadinessWaive(h.dr, h.store, h.primary, args, io.Discard)
}

// fakeMetastore holds tables as name -> partition count; nil partitions means
// the table is absent.
type fakeMetastore struct {
	tables map[string]int64
	acid   map[string]bool
}

func (m fakeMetastore) TableNames(context.Context, string) ([]string, error) {
	var names []string
	for name := range m.tables {
		names = append(names, name)
	}
	return names, nil
}
func (m fakeMetastore) Table(_ context.Context, _, table string) (readiness.TableInfo, error) {
	_, ok := m.tables[table]
	info := readiness.TableInfo{Exists: ok, TableType: "EXTERNAL_TABLE"}
	if m.acid[table] {
		info.TableType, info.Parameters = "MANAGED_TABLE", map[string]string{"transactional": "true"}
	}
	return info, nil
}
func (m fakeMetastore) PartitionCount(_ context.Context, _, table string) (int64, error) {
	return m.tables[table], nil
}

func (h *harness) reconcile(primary, dr map[string]int64) int {
	return h.reconcileACID(primary, dr, nil)
}

// reconcileACID is reconcile with some primary tables transactional.
func (h *harness) reconcileACID(primary, dr map[string]int64, acid map[string]bool) int {
	reconciler := readiness.Reconciler{Primary: fakeMetastore{tables: primary, acid: acid},
		DR: fakeMetastore{tables: dr}}
	return reconcileAndRecord(context.Background(), reconciler, h.store,
		readinessDatasets(h.dr.Readiness), "test", io.Discard)
}

func TestCaughtUpButNotReadyAfterAnUnsupportedEventThenReadyViaWaiver(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{})
	h.replicate("CREATE_TABLE", "entries")
	h.expectReady()

	// The function is skipped, the watermark moves past it, and the stream
	// stays caught up — but the dataset is no longer ready.
	h.replicate("CREATE_FUNCTION", "")
	if marks, _ := h.state.ReadWatermarks(); marks.LastHMSEventID != 2 {
		t.Fatalf("watermark = %d; the stream must keep going past an unsupported event", marks.LastHMSEventID)
	}
	out := h.expectNotReady("unsupported:CREATE_FUNCTION")
	if !strings.Contains(out, "1 CREATE_FUNCTION event(s) were skipped") || !strings.Contains(out, "event 2 on finance") {
		t.Fatalf("the reason should give the type, count and last occurrence:\n%s", out)
	}

	// A waiver needs who and why, and is recorded with both.
	if code := h.waive("--dataset", "ledger", "--condition", "unsupported:CREATE_FUNCTION", "--by", "ops-oncall",
		"--expires", "24h"); code != 2 {
		t.Fatalf("a waiver without a reason was accepted (exit %d)", code)
	}
	if code := h.waive("--dataset", "ledger", "--condition", "unsupported:CREATE_FUNCTION",
		"--by", "ops-oncall", "--reason", "function recreated on DR by hand", "--expires", "24h"); code != 0 {
		t.Fatalf("waive exit %d", code)
	}
	out = h.expectReady()
	if !strings.Contains(out, "waived [unsupported:CREATE_FUNCTION] by ops-oncall (function recreated on DR by hand") {
		t.Fatalf("a waived blocker must still be listed, with who and why:\n%s", out)
	}

	// The waiver covers what was known when it was given. A new function is a
	// new missing change.
	h.replicate("CREATE_FUNCTION", "")
	h.expectNotReady("unsupported:CREATE_FUNCTION")
}

func TestUnsupportedEventSurvivesARestartOfTheDaemon(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{})
	h.replicate("ADD_PRIMARYKEY", "entries")
	// A new daemon process: fresh tracker, same store. The event is behind
	// the watermark and will never be read again; the record must already be
	// durable.
	h.tracker = &readiness.Tracker{Datasets: readinessDatasets(h.dr.Readiness), Store: h.store}
	h.expectNotReady("unsupported:ADD_PRIMARYKEY")
}

func TestCaughtUpButNotReadyAfterAFailedReconciliation(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{Reconciliation: true})
	h.replicate("CREATE_TABLE", "entries")
	out := h.expectNotReady("reconciliation")
	if !strings.Contains(out, "requires a reconciliation and none has been recorded") ||
		!strings.Contains(out, "artio-drd readiness reconcile <config> --dataset ledger") {
		t.Fatalf("missing reconciliation should say so and say how to run one:\n%s", out)
	}

	// DR is short a partition.
	if code := h.reconcile(map[string]int64{"entries": 3}, map[string]int64{"entries": 2}); code != 1 {
		t.Fatalf("reconcile exit %d, want 1 on a mismatch", code)
	}
	out = h.expectNotReady("reconciliation")
	if !strings.Contains(out, "finance.entries partitions: primary 3, DR 2") {
		t.Fatalf("the reason should name the mismatch:\n%s", out)
	}

	if code := h.reconcile(map[string]int64{"entries": 3}, map[string]int64{"entries": 3}); code != 0 {
		t.Fatalf("reconcile exit %d, want 0", code)
	}
	h.expectReady()
}

func TestCaughtUpButNotReadyWithoutAnAuthorizationAttestation(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{AuthorizationAttestation: true})
	h.replicate("CREATE_TABLE", "entries")
	out := h.expectNotReady("authorization")
	if !strings.Contains(out, "Ranger") || !strings.Contains(out, "artio-drd readiness attest") {
		t.Fatalf("the action should point at Ranger's restore and the attest command:\n%s", out)
	}

	if code := h.attest("--dataset", "ledger", "--status", "not-restored", "--by", "sec-admin",
		"--note", "Ranger import pending"); code != 0 {
		t.Fatalf("attest exit %d", code)
	}
	out = h.expectNotReady("authorization")
	if !strings.Contains(out, "sec-admin attested") || !strings.Contains(out, "not-restored: Ranger import pending") {
		t.Fatalf("a not-restored attestation should be quoted:\n%s", out)
	}

	if code := h.attest("--dataset", "ledger", "--status", "restored", "--by", "sec-admin",
		"--note", "Ranger policies imported from export 2026-12-01", "--reference", "CHG-1042"); code != 0 {
		t.Fatalf("attest exit %d", code)
	}
	h.expectReady()
}

func TestReadyWhenEveryRequirementIsMet(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{Reconciliation: true, AuthorizationAttestation: true,
		ToleratedEventTypes: []string{"UPDATE_TABLE_COLUMN_STAT"}})
	h.replicate("CREATE_TABLE", "entries")
	// Tolerated: reported, not blocking.
	h.replicate("UPDATE_TABLE_COLUMN_STAT", "entries")
	h.reconcile(map[string]int64{"entries": 1}, map[string]int64{"entries": 1})
	h.attest("--dataset", "ledger", "--status", "restored", "--by", "sec-admin", "--note", "policies imported")
	h.expectReady()
	report, err := h.service.Report()
	if err != nil {
		t.Fatal(err)
	}
	dataset, _ := report.Dataset("ledger")
	if len(dataset.Unsupported) != 1 || !dataset.Unsupported[0].Tolerated {
		t.Fatalf("a tolerated skip must still be reported: %+v", dataset.Unsupported)
	}
}

func TestReadyViaWaiverOfReconciliationAndAuthorization(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{Reconciliation: true, AuthorizationAttestation: true})
	h.replicate("CREATE_TABLE", "entries")
	h.expectNotReady("reconciliation")
	if code := h.waive("--dataset", "ledger", "--condition", "reconciliation", "--by", "dr-lead",
		"--reason", "primary metastore unreachable; promoting on stream state", "--expires", "4h"); code != 0 {
		t.Fatalf("waive exit %d", code)
	}
	if code := h.waive("--dataset", "ledger", "--condition", "authorization", "--by", "dr-lead",
		"--reason", "dataset has no Ranger policies", "--expires", "24h"); code != 0 {
		t.Fatalf("waive exit %d", code)
	}
	out := h.expectReady()
	if !strings.Contains(out, "waived [reconciliation] by dr-lead") || !strings.Contains(out, "waived [authorization] by dr-lead") {
		t.Fatalf("both waivers should be listed:\n%s", out)
	}
}

// Every declared dataset gates the overall verdict (pentest E-5: a blocked
// "non-critical" dataset used to leave the gate READY). Naming datasets
// gates on exactly those.
func TestEveryDatasetGatesTheVerdictAndNamingNarrowsIt(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{})
	h.dr.Readiness.Datasets = append(h.dr.Readiness.Datasets,
		daemonconfig.DatasetConfig{Name: "scratch", Database: "sandbox"})
	datasets := readinessDatasets(h.dr.Readiness)
	h.tracker.Datasets, h.service.Datasets = datasets, datasets
	h.events = append(h.events, hmsstream.Notification{EventID: 1, EventType: "CREATE_FUNCTION",
		Database: "sandbox", MessageBody: "{}"})
	h.replicateExisting(1)
	if code, out := h.check(); code != 1 || !strings.Contains(out, "NOT READY: dataset scratch is not ready") {
		t.Fatalf("a blocked dataset must block the overall verdict, got %d:\n%s", code, out)
	}
	if code, out := h.check("scratch"); code != 1 || !strings.Contains(out, "dataset scratch is not ready") {
		t.Fatalf("naming the dataset must gate on it, got %d:\n%s", code, out)
	}
	if code, out := h.check("ledger"); code != 0 {
		t.Fatalf("naming only the ready dataset gates on it alone, got %d:\n%s", code, out)
	}
}

func (h *harness) replicateExisting(lastID int64) {
	h.t.Helper()
	sink := &hmsstream.MetadataSink{Replayer: tableOnlyReplayer{}, Logf: func(string, ...any) {}}
	poller := hmsstream.Poller{Source: pagedSource{h.events}, State: h.state, Sink: sink, PollInterval: time.Millisecond}
	wireReadiness(sink, &poller, h.tracker)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- poller.Run(ctx) }()
	for written := range h.state.written {
		if written == lastID {
			break
		}
	}
	cancel()
	if err := <-done; err != nil {
		h.t.Fatal(err)
	}
}
