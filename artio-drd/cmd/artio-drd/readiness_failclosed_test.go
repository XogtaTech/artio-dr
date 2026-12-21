package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/admin"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/readiness"
)

// A daemon with nothing declared used to report READY on the stream alone.
func TestCheckWithNoDeclaredDatasetIsNotReadyUnlessAllowed(t *testing.T) {
	service := &readiness.Service{Store: &readiness.MemoryStore{}, Stream: func() readiness.Stream {
		return readiness.Stream{Phase: "LIVE", Role: "ACTIVE", CaughtUp: true}
	}}
	server, err := admin.Start("127.0.0.1:0", readinessProvider{service})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	url := server.URL() + "/admin/readiness"
	var out bytes.Buffer
	if code := runReadinessCheck([]string{"--readiness-url", url}, &out); code != 1 ||
		!strings.Contains(out.String(), "NOT READY: no datasets declared") {
		t.Fatalf("exit %d:\n%s", code, out.String())
	}
	out.Reset()
	if code := runReadinessCheck([]string{"--readiness-url", url, "--allow-empty"}, &out); code != 0 {
		t.Fatalf("--allow-empty should gate on the stream alone, exit %d:\n%s", code, out.String())
	}
}

// The case the review named: a Hive ACID table that predates replication is
// missing on DR, reconciliation skips it, and the dataset must not be ready.
func TestPreExistingACIDTableMissingOnDRIsNotReady(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{Reconciliation: true})
	h.replicate("CREATE_TABLE", "entries")
	if code := h.reconcileACID(map[string]int64{"entries": 1, "balances": 4}, map[string]int64{"entries": 1},
		map[string]bool{"balances": true}); code != 0 {
		t.Fatalf("reconcile exit %d; the compared tables agree", code)
	}
	out := h.expectNotReady("excluded")
	if !strings.Contains(out, "finance.balances (Hive ACID table, found by the reconciliation") {
		t.Fatalf("the skipped ACID table must be named:\n%s", out)
	}
	if code := h.waive("--dataset", "ledger", "--condition", "excluded", "--by", "dba",
		"--reason", "balances is rebuilt on DR from the ledger", "--expires", "48h"); code != 0 {
		t.Fatalf("waive exit %d", code)
	}
	h.expectReady()
}

func TestWaiveNeedsABoundedExpiry(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{AuthorizationAttestation: true})
	h.replicate("CREATE_TABLE", "entries")
	base := []string{"--dataset", "ledger", "--condition", "authorization", "--by", "lead", "--reason", "r"}
	for _, expires := range [][]string{nil, {"--expires", "0s"}, {"--expires", "2161h"}} {
		if code := h.waive(append(append([]string{}, base...), expires...)...); code != 2 {
			t.Errorf("waive %v: exit %d, want refused", expires, code)
		}
	}
	if code := h.waive(append(base, "--expires", "2160h")...); code != 0 {
		t.Fatalf("90 days should be accepted, exit %d", code)
	}
	h.expectReady()
	// The waiver covered "no attestation on record". A later attestation
	// that says the policies are not restored is judged on its own.
	if code := h.attest("--dataset", "ledger", "--status", "not-restored", "--by", "sec", "--note", "import failed"); code != 0 {
		t.Fatalf("attest exit %d", code)
	}
	h.expectNotReady("authorization")
}

func TestReconciliationWaiverIsPinnedToTheRun(t *testing.T) {
	h := newHarness(t, daemonconfig.DatasetRequirements{Reconciliation: true})
	h.replicate("CREATE_TABLE", "entries")
	h.reconcile(map[string]int64{"entries": 3}, map[string]int64{"entries": 2})
	if code := h.waive("--dataset", "ledger", "--condition", "reconciliation", "--by", "lead",
		"--reason", "backfill in flight", "--expires", "4h"); code != 0 {
		t.Fatalf("waive exit %d", code)
	}
	h.expectReady()
	h.reconcile(map[string]int64{"entries": 5}, map[string]int64{"entries": 2})
	h.expectNotReady("reconciliation")
	// Nothing blocks on a condition that does not apply: no waiver to give.
	h.reconcile(map[string]int64{"entries": 5}, map[string]int64{"entries": 5})
	if code := h.waive("--dataset", "ledger", "--condition", "reconciliation", "--by", "lead",
		"--reason", "r", "--expires", "4h"); code != 2 {
		t.Fatalf("a waiver of a condition that does not block was accepted, exit %d", code)
	}
}

func TestCheckSendsTheAdminTokenAndRefusesPlainHTTPOffLoopback(t *testing.T) {
	service := &readiness.Service{Datasets: []readiness.Dataset{{Name: "ledger", Database: "finance", Critical: true}},
		Store: &readiness.MemoryStore{}, Stream: func() readiness.Stream {
			return readiness.Stream{Phase: "LIVE", Role: "ACTIVE", CaughtUp: true}
		}}
	server, err := admin.StartWithOptions("127.0.0.1:0", readinessProvider{service}, nil,
		admin.Options{Token: []byte("s3cret-token")})
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()
	url := server.URL() + "/admin/readiness"
	if code := runReadinessCheck([]string{"--readiness-url", url}, io.Discard); code != 1 {
		t.Fatalf("without the token the daemon must refuse, exit %d", code)
	}
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte("s3cret-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := runReadinessCheck([]string{"--readiness-url", url, "--token-file", tokenFile}, &out); code != 0 {
		t.Fatalf("with the token, exit %d:\n%s", code, out.String())
	}
	if code := runReadinessCheck([]string{"--readiness-url", "http://dr1.example:8080/admin/readiness"},
		io.Discard); code != 2 {
		t.Fatalf("plain http off loopback must be refused before any request, exit %d", code)
	}
}
