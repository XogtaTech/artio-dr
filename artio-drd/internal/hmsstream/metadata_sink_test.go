package hmsstream

import (
	"context"
	"errors"
	"testing"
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
	if got := prefix.RewriteLocation("hdfs://primary:8020/warehouse/t"); got != "hdfs://dr:8020/warehouse/t" {
		t.Fatalf("prefix location = %q", got)
	}

	relative, err := NewLocationRewrite("RELATIVE", "", "", []string{"primary"})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"table":{"sd":{"location":"hdfs://primary:8020/warehouse/t"}},"external":"s3a://bucket/t","federated":"hdfs://other:8020/t"}`
	want := `{"table":{"sd":{"location":"/warehouse/t"}},"external":"s3a://bucket/t","federated":"hdfs://other:8020/t"}`
	if got := relative.RewriteBody(body); got != want {
		t.Fatalf("relative body = %s", got)
	}
	if got := relative.RewriteLocation("hdfs://primary:8020"); got != "/" {
		t.Fatalf("root location = %q", got)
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
	rewrite, err := NewLocationRewrite("RELATIVE", "", "", nil)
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
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", nil)
	sink := &MetadataSink{Rewrite: rewrite, Replayer: &recordingReplayer{}}
	if err := sink.Handle(context.Background(), event); !errors.Is(err, ErrUnsupportedEvent) {
		t.Fatalf("error = %v, want unsupported vendor event", err)
	}
}

func TestMetadataSinkSwallowsOnlyIdempotentMarkers(t *testing.T) {
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", nil)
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

func TestMetadataSinkFailsClosedForAdapterCapabilityGap(t *testing.T) {
	rewrite, _ := NewLocationRewrite("RELATIVE", "", "", nil)
	sink := &MetadataSink{
		Rewrite:  rewrite,
		Replayer: &recordingReplayer{deny: EventAddCheck},
	}
	err := sink.Handle(context.Background(), Event{EventID: 9, Type: EventAddCheck})
	if !errors.Is(err, ErrUnsupportedEvent) {
		t.Fatalf("error = %v, want unsupported event", err)
	}
	if sink.Replayed() != 0 || sink.Ignored() != 0 {
		t.Fatalf("unsupported event changed counters")
	}
}
