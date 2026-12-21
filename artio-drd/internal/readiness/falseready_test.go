package readiness

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

// Pentest 2026-12-21 E-5: every way the gate said ready when DR could not
// serve the dataset. Each test fails closed.

// A dataset declared only by globs (or as a whole database) used to skip the
// excluded check entirely: a table the replication filter leaves out, or a
// Hive ACID table that existed before replication began, was never looked
// for, so the dataset reported ready.
func TestGlobOnlyDatasetIsNotReadyWhenItsTablesWereNeverChecked(t *testing.T) {
	globOnly := Dataset{Name: "accounts", Database: "finance", Tables: []string{"acct_*"}}
	inScope := func(_, table string) bool { return table != "acct_eu" }
	got, _ := Evaluate([]Dataset{globOnly}, State{}, caughtUp, inScope, t0).Dataset("accounts")
	if got.Ready {
		t.Fatalf("a glob dataset whose tables were never enumerated reported ready: %+v", got)
	}
}

// A waiver dated ten years ahead, with an expiry inside the 90-day lifetime
// of that date, used to waive today.
func TestFutureDatedWaiverDoesNotWaiveToday(t *testing.T) {
	future := t0.AddDate(10, 0, 0)
	expires := future.Add(24 * time.Hour)
	none := ""
	waiver := Waiver{ID: "w-future", Dataset: "ledger", Condition: ConditionAuthorization, By: "a",
		Reason: "r", At: future, ExpiresAt: &expires, AttestationID: &none}
	if waiver.Active(t0) {
		t.Fatal("a waiver dated ten years ahead is active today")
	}
	dataset := ledger(Requirements{AuthorizationAttestation: true})
	got, _ := Evaluate([]Dataset{dataset}, State{Waivers: []Waiver{waiver}}, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready || len(got.Waived) != 0 {
		t.Fatalf("a future-dated waiver waived today: %+v", got)
	}
	if !blockerMentions(got, ConditionAuthorization, "w-future", "in the future") {
		t.Fatalf("the refused waiver must be named with its reason: %+v", got.Blockers)
	}
}

// An attestation dated in the future used to satisfy any maximum age, for
// as long as the clock took to catch up with it.
func TestFutureDatedAttestationDoesNotSatisfyMaxAge(t *testing.T) {
	dataset := ledger(Requirements{AuthorizationAttestation: true, AuthorizationMaxAge: 24 * time.Hour})
	state := State{Attestations: map[string][]Attestation{"ledger": {{ID: "a-future", Dataset: "ledger",
		Status: AuthorizationRestored, By: "sec", Note: "n", At: t0.AddDate(10, 0, 0)}}}}
	got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready {
		t.Fatalf("a future-dated attestation satisfied the maximum age: %+v", got)
	}
	if !blockerMentions(got, ConditionAuthorization, "a-future", "in the future") {
		t.Fatalf("the refused attestation must be named with its reason: %+v", got.Blockers)
	}
}

// A dataset that is not ready used to leave the overall verdict ready unless
// it was marked critical: the gate passed with a blocked dataset on the page.
func TestAnyBlockedDatasetMakesTheGateNotReady(t *testing.T) {
	scratch := Dataset{Name: "scratch", Database: "sandbox", Require: Requirements{AuthorizationAttestation: true}}
	report := Evaluate([]Dataset{scratch}, State{}, caughtUp, nil, t0)
	if report.Ready {
		t.Fatalf("the gate passed with a blocked dataset: %+v", report)
	}
	found := false
	for _, reason := range report.Reasons {
		found = found || strings.Contains(reason, "dataset scratch is not ready")
	}
	if !found {
		t.Fatalf("the blocked dataset must be named in the verdict: %+v", report.Reasons)
	}
}

// A Hive ACID table that existed before replication began produces no event;
// until a reconciliation ran, nothing looked for it and the dataset reported
// ready while DR lacked the table.
func TestPreExistingACIDTableBlocksBeforeAnyReconciliation(t *testing.T) {
	dataset := Dataset{Name: "ledger", Database: "finance", Tables: []string{"entries"}}
	got, _ := Evaluate([]Dataset{dataset}, State{}, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready {
		t.Fatalf("a dataset whose tables were never inspected reported ready before reconciliation: %+v", got)
	}
}

// The fix: the primary's inventory expands the globs, and each table is
// checked against the filter exactly as a named table is.
func TestGlobsAreExpandedFromThePrimaryAndCheckedLikeNamedTables(t *testing.T) {
	primary := &metastore{tables: map[string]table{"acct_eu": {}, "acct_us": {}, "payroll": {}}}
	globOnly := Dataset{Name: "accounts", Database: "finance", Tables: []string{"acct_*"}}
	wholeDB := Dataset{Name: "finance", Database: "finance"}
	inScope := func(_, table string) bool { return table != "acct_eu" && table != "payroll" }
	state := State{Inventories: TakeInventories(context.Background(), primary,
		[]Dataset{globOnly, wholeDB}, t0)}
	report := Evaluate([]Dataset{globOnly, wholeDB}, state, caughtUp, inScope, t0)
	accounts, _ := report.Dataset("accounts")
	if accounts.Ready || len(accounts.Excluded) != 1 || accounts.Excluded[0].Object != "finance.acct_eu" ||
		accounts.Excluded[0].Reason != "outside the replication filter" {
		t.Fatalf("glob dataset: %+v", accounts)
	}
	finance, _ := report.Dataset("finance")
	if finance.Ready || len(finance.Excluded) != 2 || finance.Excluded[1].Object != "finance.payroll" {
		t.Fatalf("whole-database dataset: %+v", finance.Excluded)
	}
	if accounts.Inventory == nil || len(accounts.Inventory.Tables) != 2 {
		t.Fatalf("the inventory the verdict used must be in the report: %+v", accounts.Inventory)
	}
}

// The fix: a Hive ACID table is found at the first check, from the primary's
// inventory, with no event and no reconciliation; a waiver pinned to it
// clears it.
func TestACIDTableIsFoundAtTheFirstCheck(t *testing.T) {
	primary := &metastore{tables: map[string]table{
		"entries": {params: map[string]string{"transactional": "true"}},
		"acct_eu": {},
	}}
	dataset := ledger(Requirements{})
	state := State{Inventories: TakeInventories(context.Background(), primary, []Dataset{dataset}, t0)}
	got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready || len(got.Blockers) != 1 || got.Blockers[0].Condition != ConditionExcluded ||
		!strings.Contains(got.Blockers[0].Reason, "finance.entries (Hive ACID table, found on the primary at") {
		t.Fatalf("report = %+v", got.Blockers)
	}
	expires := t0.Add(time.Hour)
	state.Waivers = []Waiver{{ID: "w", Dataset: "ledger", Condition: ConditionExcluded, By: "dba", Reason: "r",
		At: t0, ExpiresAt: &expires, Items: []string{"finance.entries"}}}
	if got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger"); !got.Ready {
		t.Fatalf("waived: %+v", got.Blockers)
	}
}

type brokenMetastore struct{ metastore }

func (brokenMetastore) TableNames(context.Context, string) ([]string, error) {
	return nil, errors.New("connection refused")
}

// A listing that fails, or no primary metastore at all, leaves the dataset
// not ready, and no waiver covers that.
func TestNoInventoryIsNotReadyAndCannotBeWaived(t *testing.T) {
	dataset := ledger(Requirements{})
	expires := t0.Add(time.Hour)
	waiver := Waiver{ID: "w", Dataset: "ledger", Condition: ConditionInventory, By: "a", Reason: "r",
		At: t0, ExpiresAt: &expires, Items: []string{"x"}}
	for name, primary := range map[string]Metastore{"broken": &brokenMetastore{}, "none": nil} {
		state := State{Waivers: []Waiver{waiver},
			Inventories: TakeInventories(context.Background(), primary, []Dataset{dataset}, t0)}
		got, _ := Evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger")
		if got.Ready || !blockerMentions(got, ConditionInventory, "could not be listed") {
			t.Fatalf("%s: %+v", name, got)
		}
	}
	if err := ValidCondition(ConditionInventory); err == nil {
		t.Fatal("the inventory condition must not be waivable")
	}
}

// The daemon's service takes the inventory itself, so the first report after
// start-up already lists what the primary holds.
func TestServiceInventoriesThePrimaryForItsFirstReport(t *testing.T) {
	primary := &metastore{tables: map[string]table{"entries": {params: map[string]string{"transactional": "true"}}}}
	service := &Service{Datasets: []Dataset{ledger(Requirements{})}, Store: &MemoryStore{}, Primary: primary,
		Stream: func() Stream { return caughtUp }, Now: func() time.Time { return t0 }}
	report, err := service.Report()
	if err != nil {
		t.Fatal(err)
	}
	got, _ := report.Dataset("ledger")
	if report.Ready || got.Ready || len(got.Excluded) != 1 || got.Excluded[0].Object != "finance.entries" {
		t.Fatalf("report = %+v", got)
	}
	without := &Service{Datasets: []Dataset{ledger(Requirements{})}, Store: &MemoryStore{},
		Stream: func() Stream { return caughtUp }, Now: func() time.Time { return t0 }}
	if report, _ := without.Report(); report.Ready {
		t.Fatal("a service with no primary metastore reported ready")
	}
}

// Records dated in the future are refused where they are written, and a
// future-dated reconciliation does not satisfy a requirement.
func TestFutureDatedRecordsAreRefused(t *testing.T) {
	store := &MemoryStore{}
	future := time.Now().AddDate(10, 0, 0)
	expires := future.Add(time.Hour)
	none := ""
	if _, err := AddWaiver(store, Waiver{Dataset: "ledger", Condition: ConditionAuthorization, By: "a",
		Reason: "r", At: future, ExpiresAt: &expires, AttestationID: &none}); err == nil ||
		!strings.Contains(err.Error(), "in the future") {
		t.Fatalf("future waiver accepted: %v", err)
	}
	if err := RecordAttestation(store, Attestation{Dataset: "ledger", Status: AuthorizationRestored, By: "s",
		Note: "n", At: future}); err == nil || !strings.Contains(err.Error(), "in the future") {
		t.Fatalf("future attestation accepted: %v", err)
	}
	if err := RecordReconciliation(store, Reconciliation{Dataset: "ledger", At: future, Passed: true}); err == nil {
		t.Fatal("future reconciliation accepted")
	}
	// Within the allowed skew is fine.
	if err := RecordAttestation(store, Attestation{Dataset: "ledger", Status: AuthorizationRestored, By: "s",
		Note: "n", At: time.Now().Add(MaxClockSkew / 2)}); err != nil {
		t.Fatalf("an attestation within the clock skew was refused: %v", err)
	}

	dataset := ledger(Requirements{Reconciliation: true, ReconciliationMaxAge: time.Hour})
	state := State{Reconciliations: map[string]Reconciliation{"ledger": {ID: "r-future", Dataset: "ledger",
		At: t0.AddDate(10, 0, 0), Passed: true}}}
	got, _ := evaluate([]Dataset{dataset}, state, caughtUp, nil, t0).Dataset("ledger")
	if got.Ready || !blockerMentions(got, ConditionReconciliation, "r-future", "in the future") {
		t.Fatalf("future reconciliation satisfied the requirement: %+v", got)
	}
}

func blockerMentions(report DatasetReport, condition string, fragments ...string) bool {
	for _, blocker := range report.Blockers {
		if blocker.Condition != condition {
			continue
		}
		all := true
		for _, fragment := range fragments {
			all = all && strings.Contains(blocker.Reason, fragment)
		}
		if all {
			return true
		}
	}
	return false
}
