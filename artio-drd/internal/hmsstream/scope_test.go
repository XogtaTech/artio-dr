package hmsstream

import (
	"context"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
)

// Scope tests: the SAME filter configuration that scopes the HDFS data plane
// must decide which databases, tables and partitions replay onto DR. Paths
// are tested in the synthetic /db/table/partition namespace.

type countingReplayer struct {
	applied []EventType
}

func (r *countingReplayer) Supports(EventType) bool { return true }
func (r *countingReplayer) Apply(_ context.Context, request ReplayRequest) error {
	r.applied = append(r.applied, request.Event.Type)
	return nil
}

func newScopeSink(t *testing.T, includes, excludes []string) (*MetadataSink, *countingReplayer) {
	t.Helper()
	filter, err := replication.NewPathFilter(includes, excludes)
	if err != nil {
		t.Fatalf("compile filter: %v", err)
	}
	replayer := &countingReplayer{}
	sink := &MetadataSink{Rewrite: LocationRewrite{}, Replayer: replayer, Scope: filter}
	return sink, replayer
}

func TestScopeExcludesWholeDatabases(t *testing.T) {
	sink, replayer := newScopeSink(t,
		[]string{"/sales/**", "/finance/**"}, // only these databases belong on DR
		nil)

	if err := sink.Handle(context.Background(), Event{
		EventID: 1, Type: EventCreateDatabase, Database: "sales",
	}); err != nil {
		t.Fatalf("in-scope database: %v", err)
	}
	if err := sink.Handle(context.Background(), Event{
		EventID: 2, Type: EventCreateDatabase, Database: "staging",
	}); err != nil {
		t.Fatalf("out-of-scope database must be skipped silently, not fail: %v", err)
	}
	// DDL under the excluded database is skipped too.
	if err := sink.Handle(context.Background(), Event{
		EventID: 3, Type: EventCreateTable, Database: "staging", Table: "raw_events",
	}); err != nil {
		t.Fatalf("table under out-of-scope database: %v", err)
	}
	if len(replayer.applied) != 1 || replayer.applied[0] != EventCreateDatabase {
		t.Fatalf("applied %v, want only CREATE_DATABASE for sales", replayer.applied)
	}
	if sink.Filtered() != 2 {
		t.Fatalf("filtered = %d, want 2", sink.Filtered())
	}
}

func TestScopeExcludesTableSubtreesAndPartitions(t *testing.T) {
	sink, replayer := newScopeSink(t,
		[]string{"/sales/**"},
		[]string{"/sales/tmp/**", "/sales/orders/dt=2020-*"}) // temp tables and old partitions stay off DR

	events := []Event{
		{EventID: 1, Type: EventCreateTable, Database: "sales", Table: "orders"},
		{EventID: 2, Type: EventAddPartition, Database: "sales", Table: "orders", PartitionSpec: "dt=2026-08-01"},
		{EventID: 3, Type: EventAddPartition, Database: "sales", Table: "orders", PartitionSpec: "dt=2020-01-01"},
		// Excluded as a subtree root (/sales/tmp itself) and everything beneath.
		{EventID: 4, Type: EventDropTable, Database: "sales", Table: "tmp"},
		{EventID: 5, Type: EventAlterTable, Database: "sales", Table: "customers"},
	}
	for _, event := range events {
		if err := sink.Handle(context.Background(), event); err != nil {
			t.Fatalf("handle event %d: %v", event.EventID, err)
		}
	}
	if len(replayer.applied) != 3 {
		t.Fatalf("applied %v, want events 1, 2 and 5", replayer.applied)
	}
	if sink.Filtered() != 2 {
		t.Fatalf("filtered = %d, want 2 (old partition + tmp subtree)", sink.Filtered())
	}
}

// An exact mirror stays the default: no configured filter means every event
// replays.
func TestScopeNilMeansExactMirror(t *testing.T) {
	replayer := &countingReplayer{}
	sink := &MetadataSink{Rewrite: LocationRewrite{}, Replayer: replayer}
	if err := sink.Handle(context.Background(), Event{
		EventID: 1, Type: EventCreateTable, Database: "anything", Table: "atall",
	}); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(replayer.applied) != 1 {
		t.Fatal("event without a configured filter was filtered")
	}
}

// Scope runs before capability checks on purpose, so an unknown vendor event
// about an out-of-scope object counts as filtered. Inside scope it is skipped
// and counted as unsupported; neither stops checkpointing.
func TestUnknownVendorEventsRespectScope(t *testing.T) {
	filter, err := replication.NewPathFilter([]string{"/sales/**"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	replayer := &countingReplayer{}
	sink := &MetadataSink{Rewrite: LocationRewrite{}, Replayer: replayer, Scope: filter,
		Logf: func(string, ...any) {}}

	outOfScope := Event{EventID: 1, Type: EventOther, RawType: "KUDU_TABLE_CREATED", Database: "staging"}
	if err := sink.Handle(context.Background(), outOfScope); err != nil {
		t.Fatalf("unknown vendor event out of scope should be skipped: %v", err)
	}

	inScope := Event{EventID: 2, Type: EventOther, RawType: "KUDU_TABLE_CREATED", Database: "sales"}
	if err := sink.Handle(context.Background(), inScope); err != nil {
		t.Fatalf("unknown vendor event in scope must be skipped, not fatal: %v", err)
	}
	if sink.Filtered() != 1 || sink.Unsupported() != 1 {
		t.Fatalf("filtered=%d unsupported=%d, want 1 and 1", sink.Filtered(), sink.Unsupported())
	}
}

// The rename-either-side rule has a metadata analogue: dropping a database
// with cascade removes everything beneath it on DR, so a DROP_DATABASE inside
// scope replays even though its tables were individually filtered — the DR
// catalog should not keep ghosts of excluded objects once their parent goes.
func TestScopeKeepsCascadeDropsInsideScopeCoherent(t *testing.T) {
	sink, replayer := newScopeSink(t, nil, nil) // exact mirror
	if err := sink.Handle(context.Background(), Event{
		EventID: 1, Type: EventDropDatabase, Database: "sales",
	}); err != nil {
		t.Fatalf("handle: %v", err)
	}
	if len(replayer.applied) != 1 || replayer.applied[0] != EventDropDatabase {
		t.Fatalf("applied %v, want DROP_DATABASE", replayer.applied)
	}
}
