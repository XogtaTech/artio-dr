package readiness

import (
	"context"
	"strings"
	"testing"
	"time"
)

// No declared dataset is nothing judged: the verdict must not be ready.
func TestNoDatasetsDeclaredIsNotReady(t *testing.T) {
	report := Evaluate(nil, State{}, caughtUp, nil, t0)
	if report.Ready || !report.NoDatasets || len(report.Reasons) != 1 ||
		!strings.Contains(report.Reasons[0], "no datasets declared") {
		t.Fatalf("report = %+v", report)
	}
}

// A Hive ACID table that existed before replication began produces no event,
// so only reconciliation finds it. Skipping it used to leave the run Passed
// and the dataset ready while DR lacked the table.
func TestTablesReconciliationSkippedBlockUntilWaived(t *testing.T) {
	primary := &metastore{tables: map[string]table{
		"entries": {},
		"acct_eu": {params: map[string]string{"transactional": "true"}},
		"acct_us": {},
	}}
	dr := &metastore{tables: map[string]table{"entries": {}}}
	dataset := ledger(Requirements{Reconciliation: true})
	reconciler := Reconciler{Primary: primary, DR: dr, Now: func() time.Time { return t0 },
		InScope: func(_, table string) bool { return table != "acct_us" }}
	result := reconciler.Reconcile(context.Background(), dataset, "ops")
	if !result.Passed || len(result.Skipped) != 2 || result.ID == "" {
		t.Fatalf("result = %+v; the compared tables agree, two were skipped", result)
	}
	store := &MemoryStore{}
	if err := RecordReconciliation(store, result); err != nil {
		t.Fatal(err)
	}
	state, _ := LoadState(store)
	got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready || len(got.Blockers) != 1 || got.Blockers[0].Condition != ConditionExcluded ||
		!strings.Contains(got.Blockers[0].Reason, "finance.acct_eu (Hive ACID table, found by the reconciliation") ||
		!strings.Contains(got.Blockers[0].Reason, "finance.acct_us (outside the replication filter") {
		t.Fatalf("each skipped table must block: %+v", got.Blockers)
	}
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionExcluded, By: "dba",
		Reason: "rebuilt on DR from the lake", At: t0, ExpiresAt: in(24 * time.Hour),
		Items: []string{"finance.acct_eu", "finance.acct_us"}}); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); !got.Ready {
		t.Fatalf("waived: %+v", got.Blockers)
	}
	// A later run that finds another ACID table blocks again.
	primary.tables["acct_apac"] = table{params: map[string]string{"transactional": "true"}}
	if err := RecordReconciliation(store, reconciler.Reconcile(context.Background(), dataset, "ops")); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); got.Ready ||
		!strings.Contains(got.Blockers[0].Reason, "finance.acct_apac") {
		t.Fatalf("a newly skipped table must block: %+v", got.Blockers)
	}
}

func TestWaiversMustExpireWithinTheMaximumAndBePinned(t *testing.T) {
	store := &MemoryStore{}
	none := ""
	through := int64(4)
	for name, waiver := range map[string]Waiver{
		"no expiry": {Condition: ConditionAuthorization, AttestationID: &none},
		"expiry before it was given": {Condition: ConditionAuthorization, AttestationID: &none,
			ExpiresAt: in(-time.Hour)},
		"longer than 90 days": {Condition: ConditionAuthorization, AttestationID: &none,
			ExpiresAt: in(MaxWaiverLifetime + time.Hour)},
		"unpinned authorization":  {Condition: ConditionAuthorization, ExpiresAt: in(time.Hour)},
		"unpinned reconciliation": {Condition: ConditionReconciliation, ExpiresAt: in(time.Hour)},
		"unpinned excluded":       {Condition: ConditionExcluded, ExpiresAt: in(time.Hour)},
		"unpinned events":         {Condition: "unsupported:CREATE_FUNCTION", ExpiresAt: in(time.Hour)},
	} {
		waiver.Dataset, waiver.By, waiver.Reason, waiver.At = "ledger", "a", "r", t0
		if _, err := AddWaiver(store, waiver); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	for name, waiver := range map[string]Waiver{
		"authorization":  {Condition: ConditionAuthorization, AttestationID: &none},
		"reconciliation": {Condition: ConditionReconciliation, ReconciliationID: &none},
		"excluded":       {Condition: ConditionExcluded, Items: []string{"finance.entries"}},
		"events":         {Condition: "unsupported:CREATE_FUNCTION", ThroughEventID: &through},
	} {
		waiver.Dataset, waiver.By, waiver.Reason, waiver.At = "ledger", "a", "r", t0
		waiver.ExpiresAt = in(MaxWaiverLifetime)
		if _, err := AddWaiver(store, waiver); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	// A record without an expiry, or longer than the maximum, never applies.
	if (Waiver{At: t0}).Active(t0) || (Waiver{At: t0, ExpiresAt: in(MaxWaiverLifetime + time.Second)}).Active(t0) {
		t.Fatal("an unbounded waiver must not apply")
	}
}

// A reconciliation waiver covers the run on record when it was given: a
// later failing run is judged on its own.
func TestReconciliationWaiverCoversOnlyTheRunItWasGivenFor(t *testing.T) {
	store := &MemoryStore{}
	dataset := ledger(Requirements{Reconciliation: true})
	failed := Reconciliation{ID: "run-1", Dataset: "ledger", At: t0, MismatchCount: 1,
		Mismatches: []Mismatch{{Object: "finance.entries", Check: "partitions", Primary: "3", DR: "2"}}}
	if err := RecordReconciliation(store, failed); err != nil {
		t.Fatal(err)
	}
	run := "run-1"
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionReconciliation, By: "lead",
		Reason: "partition backfill in flight", At: t0, ExpiresAt: in(24 * time.Hour), ReconciliationID: &run}); err != nil {
		t.Fatal(err)
	}
	state, _ := LoadState(store)
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); !got.Ready {
		t.Fatalf("the waived run should be ready: %+v", got.Blockers)
	}
	failed.ID = "run-2"
	failed.Mismatches[0].Object = "finance.acct_eu"
	if err := RecordReconciliation(store, failed); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); got.Ready ||
		got.Blockers[0].Condition != ConditionReconciliation {
		t.Fatalf("a later failing run must block again: %+v", got)
	}
}

// An authorization waiver covers the attestation on record when it was
// given: a later "not-restored" attestation blocks again.
func TestAuthorizationWaiverCoversOnlyTheAttestationItWasGivenFor(t *testing.T) {
	store := &MemoryStore{}
	dataset := ledger(Requirements{AuthorizationAttestation: true})
	none := ""
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionAuthorization, By: "lead",
		Reason: "no Ranger policies yet", At: t0, ExpiresAt: in(24 * time.Hour), AttestationID: &none}); err != nil {
		t.Fatal(err)
	}
	state, _ := LoadState(store)
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); !got.Ready {
		t.Fatalf("the waived absence should be ready: %+v", got.Blockers)
	}
	if err := RecordAttestation(store, Attestation{Dataset: "ledger", Status: AuthorizationNotRestored,
		By: "sec", Note: "policy import failed", At: t0.Add(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	state, _ = LoadState(store)
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0.Add(2*time.Minute)).Dataset("ledger"); got.Ready ||
		!strings.Contains(got.Blockers[0].Reason, "not-restored") {
		t.Fatalf("a later attestation must be judged on its own: %+v", got)
	}
}
