package hmsstream

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/acid"
)

type recordingReplayer struct {
	requests []ReplayRequest
	err      error
	deny     EventType
}

func (replayer *recordingReplayer) Supports(eventType EventType) bool {
	return eventType != replayer.deny
}

func (replayer *recordingReplayer) Apply(_ context.Context, request ReplayRequest) error {
	replayer.requests = append(replayer.requests, request)
	return replayer.err
}

func TestLocationRewriteSupportsPrefixAndRelativeHDFSLocations(t *testing.T) {
	prefix, err := NewLocationRewrite("PREFIX", "hdfs://primary:8020", "hdfs://dr:8020", nil)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := prefix.RewriteLocation("hdfs://primary:8020/warehouse/t"); err != nil || got != "hdfs://dr:8020/warehouse/t" {
		t.Fatalf("prefix location = %q, %v", got, err)
	}

	relative, err := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"table":{"sd":{"location":"hdfs://primary:8020/warehouse/t"}},"external":"s3a://bucket/t","federated":"hdfs://other:8020/t"}`
	want := `{"table":{"sd":{"location":"/warehouse/t"}},"external":"s3a://bucket/t","federated":"hdfs://other:8020/t"}`
	if got, err := relative.RewriteBody(body); err != nil || got != want {
		t.Fatalf("relative body = %s, %v", got, err)
	}
	if got, err := relative.RewriteLocation("hdfs://primary:8020"); err != nil || got != "/" {
		t.Fatalf("root location = %q, %v", got, err)
	}
}

func TestMetadataSinkPreservesVersionSpecificEnvelopeAndRewritesLocations(t *testing.T) {
	rewrite, err := NewLocationRewrite("PREFIX", "hdfs://primary:8020", "hdfs://dr:8020", nil)
	if err != nil {
		t.Fatal(err)
	}
	replayer := &recordingReplayer{}
	sink := &MetadataSink{Rewrite: rewrite, Replayer: replayer}
	event := Normalize(Notification{
		EventID:       42,
		EventType:     "CREATE_TABLE",
		MessageFormat: "json-0.2",
		MessageBody:   `{"tableObj":{"sd":{"location":"hdfs://primary:8020/warehouse/t"}},"vendorExtension":{"preserved":true}}`,
	})

	if err := sink.Handle(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	if len(replayer.requests) != 1 {
		t.Fatalf("requests = %d", len(replayer.requests))
	}
	request := replayer.requests[0]
	if request.Event.MessageFormat != "json-0.2" || request.RewrittenBody == request.Event.MessageBody {
		t.Fatalf("version envelope was not preserved and rewritten: %#v", request)
	}
	if sink.Replayed() != 1 || sink.Ignored() != 0 {
		t.Fatalf("counters replayed=%d ignored=%d", sink.Replayed(), sink.Ignored())
	}
}

func TestMetadataSinkAppliesDDLBreadthAndSkipsInformationalEvents(t *testing.T) {
	rewrite, err := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	if err != nil {
		t.Fatal(err)
	}
	replayer := &recordingReplayer{}
	sink := &MetadataSink{Rewrite: rewrite, Replayer: replayer}
	types := []EventType{
		EventCreateDatabase, EventAlterDatabase, EventDropDatabase,
		EventCreateTable, EventAlterTable, EventDropTable,
		EventAddPartition, EventAlterPartition, EventDropPartition,
		EventCreateFunction, EventDropFunction,
		EventCreateCatalog, EventAlterCatalog, EventDropCatalog,
		EventCreateISchema, EventAlterISchema, EventDropISchema,
		EventAddSchemaVer, EventAlterSchemaVer, EventDropSchemaVer,
		EventUpdateTableStat, EventDeleteTableStat,
		EventUpdatePartStat, EventDeletePartStat,
		EventAddPrimaryKey, EventAddForeignKey, EventAddUnique,
		EventAddNotNull, EventAddDefault, EventAddCheck, EventDropConstraint,
	}
	for index, eventType := range types {
		if err := sink.Handle(context.Background(), Event{EventID: int64(index + 1), Type: eventType}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Handle(context.Background(), Event{EventID: 20, Type: EventInsert}); err != nil {
		t.Fatal(err)
	}
	for index, eventType := range []EventType{
		EventOpenTxn, EventCommitTxn, EventAbortTxn,
		EventAllocWriteID, EventAcidWrite, EventBatchAcidWrite,
	} {
		if err := sink.Handle(context.Background(), Event{EventID: int64(30 + index), Type: eventType}); err != nil {
			t.Fatal(err)
		}
	}
	if len(replayer.requests) != len(types) || sink.Ignored() != 7 {
		t.Fatalf("requests=%d ignored=%d", len(replayer.requests), sink.Ignored())
	}
}

func TestNormalizeCoversHive313EventMatrix(t *testing.T) {
	wireTypes := []string{
		"CREATE_DATABASE", "DROP_DATABASE", "ALTER_DATABASE",
		"CREATE_TABLE", "DROP_TABLE", "ALTER_TABLE",
		"ADD_PARTITION", "DROP_PARTITION", "ALTER_PARTITION",
		"INSERT", "CREATE_FUNCTION", "DROP_FUNCTION",
		"ADD_PRIMARYKEY", "ADD_FOREIGNKEY", "ADD_UNIQUECONSTRAINT",
		"ADD_NOTNULLCONSTRAINT", "DROP_CONSTRAINT",
		"CREATE_ISCHEMA", "ALTER_ISCHEMA", "DROP_ISCHEMA",
		"ADD_SCHEMA_VERSION", "ALTER_SCHEMA_VERSION", "DROP_SCHEMA_VERSION",
		"CREATE_CATALOG", "DROP_CATALOG", "ALTER_CATALOG",
		"OPEN_TXN", "COMMIT_TXN", "ABORT_TXN", "ALLOC_WRITE_ID_EVENT",
	}
	for _, wireType := range wireTypes {
		event := Normalize(Notification{EventType: wireType})
		if event.Type == EventOther {
			t.Errorf("Hive 3.1.3 event %s normalized as OTHER", wireType)
		}
	}
	if got := Normalize(Notification{EventType: "ALLOC_WRITE_ID"}).Type; got != EventAllocWriteID {
		t.Fatalf("distribution alias = %s", got)
	}
}

func TestNormalizePreservesUnknownVendorEventType(t *testing.T) {
	event := Normalize(Notification{EventType: "CDP_VENDOR_EVENT"})
	if event.Type != EventOther || event.RawType != "CDP_VENDOR_EVENT" || !event.Replayable() {
		t.Fatalf("vendor event = %#v", event)
	}
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	var labels []string
	var logged []string
	replayer := &recordingReplayer{}
	sink := &MetadataSink{Rewrite: rewrite, Replayer: replayer,
		OnUnsupported: func(eventType string) { labels = append(labels, eventType) },
		Logf:          func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }}
	if err := sink.Handle(context.Background(), event); err != nil {
		t.Fatalf("vendor event must be skipped, not fatal: %v", err)
	}
	if len(replayer.requests) != 0 || sink.Unsupported() != 1 {
		t.Fatalf("requests=%d unsupported=%d", len(replayer.requests), sink.Unsupported())
	}
	// The label is the bounded type, the log names the vendor's own.
	if len(labels) != 1 || labels[0] != "OTHER" {
		t.Fatalf("labels = %v, want [OTHER]", labels)
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "CDP_VENDOR_EVENT") {
		t.Fatalf("logged = %v", logged)
	}
}

func TestMetadataSinkSwallowsOnlyIdempotentMarkers(t *testing.T) {
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	for _, marker := range []error{ErrAlreadyExists, ErrNoSuchObject} {
		sink := &MetadataSink{Rewrite: rewrite, Replayer: &recordingReplayer{err: marker}}
		if err := sink.Handle(context.Background(), Event{EventID: 1, Type: EventCreateTable}); err != nil {
			t.Fatal(err)
		}
	}
	sink := &MetadataSink{Rewrite: rewrite, Replayer: &recordingReplayer{err: errors.New("transport failed")}}
	if err := sink.Handle(context.Background(), Event{EventID: 2, Type: EventAlterTable}); err == nil {
		t.Fatal("expected non-idempotent replay failure")
	}
}

// An event the replayer cannot apply is skipped and counted per type, and the
// warning is rate-limited: a metastore writing statistics for every query must
// not write a log line for each one.
func TestMetadataSinkSkipsAndCountsAdapterCapabilityGap(t *testing.T) {
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	counts := map[string]int{}
	warnings := 0
	sink := &MetadataSink{
		Rewrite:       rewrite,
		Replayer:      &recordingReplayer{deny: EventAddCheck},
		OnUnsupported: func(eventType string) { counts[eventType]++ },
		Logf:          func(string, ...any) { warnings++ },
	}
	for id := int64(1); id <= 3; id++ {
		if err := sink.Handle(context.Background(), Event{EventID: id, Type: EventAddCheck}); err != nil {
			t.Fatalf("event %d: %v", id, err)
		}
	}
	if sink.Unsupported() != 3 || counts["ADD_CHECKCONSTRAINT"] != 3 {
		t.Fatalf("unsupported=%d counts=%v", sink.Unsupported(), counts)
	}
	if warnings != 1 {
		t.Fatalf("warnings = %d, want 1 inside the rate-limit interval", warnings)
	}
	if sink.Replayed() != 0 || sink.Ignored() != 0 {
		t.Fatalf("unsupported event changed replayed/ignored counters")
	}
}

// A replayer that says it supports a type but then reports it unsupported is
// handled the same way: skipped, not fatal.
func TestMetadataSinkSkipsUnsupportedErrorFromApply(t *testing.T) {
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	sink := &MetadataSink{Rewrite: rewrite, Logf: func(string, ...any) {},
		Replayer: &recordingReplayer{err: fmt.Errorf("%w: X", ErrUnsupportedEvent)}}
	if err := sink.Handle(context.Background(), Event{EventID: 1, Type: EventCreateFunction}); err != nil {
		t.Fatal(err)
	}
	if sink.Unsupported() != 1 {
		t.Fatalf("unsupported = %d", sink.Unsupported())
	}
}

// hiveTableBody is a notification body as Hive writes it: the table object in
// Thrift TJSON, embedded as a string under key.
func hiveTableBody(key, database, table string, transactional bool) string {
	params := `{}`
	count := 0
	if transactional {
		params = `{"transactional":"true","transactional_properties":"insert_only"}`
		count = 2
	}
	object := fmt.Sprintf(`{"1":{"str":%q},"2":{"str":%q},"7":{"rec":{"2":{"str":"hdfs://primary:8020/warehouse/%s.db/%s"}}},"9":{"map":["str","str",%d,%s]}}`,
		table, database, database, table, count, params)
	return fmt.Sprintf(`{%q:%q}`, key, object)
}

func TestMetadataSinkWithholdsACIDTables(t *testing.T) {
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", []string{"primary:8020"})
	replayer := &recordingReplayer{}
	guard := &acid.Guard{Logf: func(string, ...any) {}}
	sink := &MetadataSink{Rewrite: rewrite, Replayer: replayer, ACID: guard}
	handle := func(event Event) {
		t.Helper()
		if err := sink.Handle(context.Background(), event); err != nil {
			t.Fatalf("event %d: %v", event.EventID, err)
		}
	}

	// A transactional table is never created on DR, and neither are its
	// partitions, even from events whose body does not repeat the parameters.
	handle(Event{EventID: 1, Type: EventCreateTable, Database: "sales", Table: "orders",
		MessageBody: hiveTableBody("tableObjJson", "sales", "orders", true)})
	handle(Event{EventID: 2, Type: EventAddPartition, Database: "sales", Table: "orders",
		MessageBody: `{"partitionListJson":[]}`})
	handle(Event{EventID: 3, Type: EventAddPrimaryKey, Database: "sales", Table: "orders"})

	// An ordinary table replays.
	handle(Event{EventID: 4, Type: EventCreateTable, Database: "sales", Table: "customers",
		MessageBody: hiveTableBody("tableObjJson", "sales", "customers", false)})

	// Converted by ALTER: that ALTER and everything after it is withheld.
	handle(Event{EventID: 5, Type: EventAlterTable, Database: "sales", Table: "customers",
		MessageBody: hiveTableBody("tableObjAfterJson", "sales", "customers", true)})
	handle(Event{EventID: 6, Type: EventAddPartition, Database: "sales", Table: "customers",
		MessageBody: `{"partitionListJson":[]}`})

	if len(replayer.requests) != 1 || replayer.requests[0].Event.EventID != 4 {
		t.Fatalf("replayed %d events, want only event 4", len(replayer.requests))
	}
	if guard.MetadataEventsSkipped() != 5 {
		t.Fatalf("ACID events skipped = %d, want 5", guard.MetadataEventsSkipped())
	}
	if got := guard.Tables(); len(got) != 2 || got[0] != "sales.customers" || got[1] != "sales.orders" {
		t.Fatalf("excluded tables = %v", got)
	}
	// The data plane shares the guard: the converted table's files stop too.
	if !guard.SkipPath("/warehouse/sales.db/customers/000000_0") {
		t.Fatal("file stream would still copy the converted table")
	}
}

type scopeFunc func(string) bool

func (scope scopeFunc) ShouldReplicate(path string) bool { return scope(path) }

// Every event the sink passes over reaches OnSkip with its reason; events it
// applies, or that carry nothing to replay, do not.
func TestMetadataSinkReportsEverySkipWithItsReason(t *testing.T) {
	type skip struct {
		id     int64
		reason SkipReason
	}
	var skips []skip
	sink := &MetadataSink{
		Replayer: &recordingReplayer{deny: EventCreateFunction},
		Scope:    scopeFunc(func(path string) bool { return !strings.HasPrefix(path, "/tmp") }),
		ACID:     &acid.Guard{},
		Logf:     func(string, ...any) {},
		OnSkip:   func(event Event, reason SkipReason) { skips = append(skips, skip{event.EventID, reason}) },
	}
	acidBody := `{"tableObjJson":"{\"1\":{\"str\":\"t\"},\"2\":{\"str\":\"sales\"},\"9\":{\"map\":[\"str\",\"str\",1,{\"transactional\":\"true\"}]}}"}`
	for _, notification := range []Notification{
		{EventID: 1, EventType: "CREATE_TABLE", Database: "sales", Table: "orders"},
		{EventID: 2, EventType: "CREATE_FUNCTION", Database: "sales"},
		{EventID: 3, EventType: "CREATE_TABLE", Database: "tmp", Table: "scratch"},
		{EventID: 4, EventType: "INSERT", Database: "sales", Table: "orders"},
		{EventID: 5, EventType: "CREATE_TABLE", Database: "sales", Table: "t", MessageBody: acidBody},
		{EventID: 6, EventType: "VENDOR_THING", Database: "sales"},
	} {
		if err := sink.Handle(context.Background(), Normalize(notification)); err != nil {
			t.Fatal(err)
		}
	}
	want := []skip{{2, SkipUnsupported}, {3, SkipOutOfScope}, {5, SkipACID}, {6, SkipUnsupported}}
	if fmt.Sprint(skips) != fmt.Sprint(want) {
		t.Fatalf("skips = %v, want %v", skips, want)
	}
}
