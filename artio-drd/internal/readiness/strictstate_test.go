package readiness

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// A reconciliation stored before the skipped tables were renamed to
// skippedTables: it passed, and it skipped a Hive ACID table DR does not
// hold. Read leniently, the skipped list was dropped while passed survived,
// and the dataset showed ready.
const oldShapeReconciliations = `{"datasets":{"ledger":{"dataset":"ledger","at":"2026-12-01T12:00:00Z",` +
	`"by":"ops","passed":true,"tablesCompared":1,"totals":{},"mismatchCount":0,"skipped":["finance.acct_eu"]}}}`

func oldShapeStore() *MemoryStore {
	return &MemoryStore{Documents: map[string][]byte{DocReconciliations: []byte(oldShapeReconciliations)}}
}

func TestOldShapeReconciliationIsNotReadyAndNamesReconcileRequired(t *testing.T) {
	state, err := LoadState(oldShapeStore())
	if err != nil {
		t.Fatal(err)
	}
	for _, require := range []Requirements{{}, {Reconciliation: true}} {
		got, _ := evaluate([]Dataset{ledger(require)}, state, caughtUp, nil, t0).Dataset("ledger")
		if got.Ready || len(got.Blockers) != 1 || got.Blockers[0].Condition != ConditionReconciliation ||
			!strings.Contains(got.Blockers[0].Reason, ReconcileRequired) ||
			!strings.Contains(got.Blockers[0].Reason, `unknown field "skipped"`) {
			t.Fatalf("require %+v: report = %+v", require, got)
		}
		if got.Reconciliation == nil || got.Reconciliation.Passed ||
			!strings.Contains(got.Reconciliation.Error, ReconcileRequired) {
			t.Fatalf("the record must read as failed, naming why: %+v", got.Reconciliation)
		}
	}
}

func TestUnreadableReconciliationCannotBeWaived(t *testing.T) {
	store := oldShapeStore()
	state, _ := LoadState(store)
	got, _ := evaluate([]Dataset{ledger(Requirements{})}, state, caughtUp, nil, t0).Dataset("ledger")
	run := RecordKey(got.Reconciliation)
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionReconciliation, By: "lead",
		Reason: "looks fine", At: t0, ExpiresAt: in(24 * time.Hour), ReconciliationID: &run}); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := evaluate([]Dataset{ledger(Requirements{})}, state, caughtUp, nil, t0).Dataset("ledger"); got.Ready ||
		len(got.Waived) != 0 {
		t.Fatalf("an unreadable record must not be waivable: %+v", got)
	}
}

// Reconciling another dataset leaves the unreadable record as stored; only
// reconciling its own dataset replaces it.
func TestReconcileReplacesOnlyItsOwnUnreadableRecord(t *testing.T) {
	store := oldShapeStore()
	other := Reconciliation{ID: "run-o", Dataset: "orders", At: t0, By: "ops", Passed: true}
	if err := RecordReconciliation(store, other); err != nil {
		t.Fatal(err)
	}
	var stored storedReconciliationsDoc
	if err := json.Unmarshal(store.Documents[DocReconciliations], &stored); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(stored.Datasets["ledger"]), `"skipped"`) {
		t.Fatalf("the ledger record was rewritten: %s", stored.Datasets["ledger"])
	}
	state, _ := LoadState(store)
	if state.Reconciliations["ledger"].Unreadable == "" || state.Reconciliations["orders"].Unreadable != "" {
		t.Fatalf("state = %+v", state.Reconciliations)
	}
	if err := RecordReconciliation(store, Reconciliation{ID: "run-l", Dataset: "ledger", At: t0, By: "ops",
		Passed: true}); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := evaluate([]Dataset{ledger(Requirements{Reconciliation: true})}, state, caughtUp, nil, t0).
		Dataset("ledger"); !got.Ready {
		t.Fatalf("a fresh reconciliation should be ready: %+v", got.Blockers)
	}
}

func TestStoredRecordsInAnyOtherShapeAreRefused(t *testing.T) {
	cases := []struct {
		name, document, payload, want string
	}{
		{"record filed under another dataset", DocReconciliations,
			`{"datasets":{"ledger":{"dataset":"orders","at":"2026-12-01T12:00:00Z","by":"ops","passed":true,` +
				`"tablesCompared":0,"totals":{},"mismatchCount":0}}}`, ReconcileRequired},
		{"unknown key in a record", DocReconciliations,
			`{"datasets":{"ledger":{"dataset":"ledger","passed":true,"surplus":1}}}`, ReconcileRequired},
	}
	for _, c := range cases {
		state, err := LoadState(&MemoryStore{Documents: map[string][]byte{c.document: []byte(c.payload)}})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		got, _ := evaluate([]Dataset{ledger(Requirements{})}, state, caughtUp, nil, t0).Dataset("ledger")
		if got.Ready || !strings.Contains(got.Blockers[0].Reason, c.want) {
			t.Fatalf("%s: %+v", c.name, got)
		}
	}
	// Whole documents in another shape fail the load, so the verdict is an
	// error (not ready) rather than a state with the unknown part dropped.
	for name, payload := range map[string]string{
		DocWaivers:         `{"waivers":[{"dataset":"ledger","condition":"excluded","by":"a","reason":"b","item":["x"]}]}`,
		DocAttestations:    `{"datasets":{},"history":{}}`,
		DocSkipped:         `{"excluded":{},"dropped":true}`,
		DocReconciliations: `{"datasets":{},"version":2}`,
	} {
		if _, err := LoadState(&MemoryStore{Documents: map[string][]byte{name: []byte(payload)}}); err == nil ||
			!strings.Contains(err.Error(), name) || !strings.Contains(err.Error(), "unknown field") {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	if _, err := LoadState(&MemoryStore{Documents: map[string][]byte{DocWaivers: []byte(`{"waivers":[]} {}`)}}); err == nil {
		t.Fatal("trailing data after a document must be refused")
	}
}
