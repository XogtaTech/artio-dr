package hmsthrift

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/hmsstream"
	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

type fixedSource struct{ notifications []hmsstream.Notification }

func (source fixedSource) GetNextNotifications(context.Context, int64, int) ([]hmsstream.Notification, error) {
	return source.notifications, nil
}

// checkpointState stops the poller once the watermark has been written, so
// the test reads exactly one pass.
type checkpointState struct {
	mu         sync.Mutex
	watermarks zkstate.Watermarks
	written    chan struct{}
}

func (state *checkpointState) Connected() bool { return true }
func (state *checkpointState) Role() string    { return "ACTIVE" }
func (state *checkpointState) ReadWatermarks() (zkstate.Watermarks, error) {
	state.mu.Lock()
	defer state.mu.Unlock()
	return state.watermarks, nil
}
func (state *checkpointState) UpdateHMSWatermark(eventID int64, updatedAt time.Time) error {
	state.mu.Lock()
	state.watermarks.LastHMSEventID = eventID
	state.mu.Unlock()
	select {
	case state.written <- struct{}{}:
	default:
	}
	return nil
}

// recordedCall is one write the fake metastore received: the method and its
// first string argument.
type recordedCall struct{ method, firstArg string }

// startRecordingMetastore answers every call with an empty success result and
// records what it was asked.
func startRecordingMetastore(t *testing.T) (*fakeMetastore, func() []recordedCall) {
	var mu sync.Mutex
	var calls []recordedCall
	fake := startFake(t, func(method string, r *reader) []byte {
		call := recordedCall{method: method}
		for {
			fieldType, id, err := r.readFieldBegin()
			if err != nil || fieldType == typeStop {
				break
			}
			if id == 1 && fieldType == typeString {
				call.firstArg, _ = r.readString()
				continue
			}
			if err := r.skipValue(fieldType); err != nil {
				break
			}
		}
		mu.Lock()
		calls = append(calls, call)
		mu.Unlock()
		w := replyHeader(method)
		w.writeFieldStop()
		return w.buf
	})
	return fake, func() []recordedCall {
		mu.Lock()
		defer mu.Unlock()
		return append([]recordedCall(nil), calls...)
	}
}

// The real Replayer, behind the real sink and poller: events it cannot replay
// are skipped and counted, the stream keeps going, and the watermark moves
// past them. Before this, the first CREATE_FUNCTION in scope returned
// ErrUnsupportedEvent out of pollOnce and stopped the metadata stream.
func TestUnsupportedEventsDoNotHaltTheStreamAndTheCursorAdvances(t *testing.T) {
	fake, calls := startRecordingMetastore(t)
	replayer := NewReplayer(fake.addr(), 5*time.Second)
	defer replayer.Close()

	database := `{"1":{"str":"sales"},"3":{"str":"hdfs://primary:8020/warehouse/sales.db"},"4":{"map":["str","str",1,{"owner":"finance"}]}}`
	alterBody, _ := json.Marshal(map[string]string{
		"db":              "sales",
		"dbObjBeforeJson": `{"1":{"str":"sales"}}`,
		"dbObjAfterJson":  database,
	})
	source := fixedSource{notifications: []hmsstream.Notification{
		{EventID: 11, EventType: "CREATE_FUNCTION", Database: "sales", MessageBody: `{"functionObjJson":"{}"}`},
		{EventID: 12, EventType: "ADD_PRIMARYKEY", Database: "sales", Table: "orders", MessageBody: `{}`},
		{EventID: 13, EventType: "UPDATE_TABLE_COLUMN_STAT", Database: "sales", Table: "orders", MessageBody: `{}`},
		{EventID: 14, EventType: "COMMIT_COMPACTION", Database: "sales", Table: "orders", MessageBody: `{}`},
		{EventID: 15, EventType: "ALTER_DATABASE", Database: "sales", MessageBody: string(alterBody)},
	}}
	state := &checkpointState{watermarks: zkstate.Watermarks{LastHMSEventID: 10}, written: make(chan struct{}, 1)}
	unsupported := map[string]int{}
	var unsupportedMu sync.Mutex
	sink := &hmsstream.MetadataSink{
		Replayer: replayer,
		OnUnsupported: func(eventType string) {
			unsupportedMu.Lock()
			unsupported[eventType]++
			unsupportedMu.Unlock()
		},
		Logf: func(string, ...any) {},
	}
	poller := hmsstream.Poller{Source: source, State: state, Sink: sink, PollInterval: time.Hour}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- poller.Run(ctx) }()
	select {
	case <-state.written:
	case err := <-done:
		t.Fatalf("poller stopped before checkpointing: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("poller never checkpointed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("poller returned %v", err)
	}

	if marks, _ := state.ReadWatermarks(); marks.LastHMSEventID != 15 {
		t.Fatalf("watermark = %d, want 15: the cursor must advance past skipped events", marks.LastHMSEventID)
	}
	if sink.Unsupported() != 4 || sink.Replayed() != 1 {
		t.Fatalf("unsupported=%d replayed=%d, want 4 and 1", sink.Unsupported(), sink.Replayed())
	}
	unsupportedMu.Lock()
	for _, eventType := range []string{"CREATE_FUNCTION", "ADD_PRIMARYKEY", "UPDATE_TABLE_COLUMN_STAT", "OTHER"} {
		if unsupported[eventType] != 1 {
			t.Errorf("unsupported[%s] = %d, want 1 (all: %v)", eventType, unsupported[eventType], unsupported)
		}
	}
	unsupportedMu.Unlock()
	got := calls()
	if len(got) != 1 || got[0].method != "alter_database" || got[0].firstArg != "sales" {
		t.Fatalf("metastore calls = %+v, want one alter_database(sales)", got)
	}
}

func TestAlterDatabaseIsSupported(t *testing.T) {
	if !NewReplayer("127.0.0.1:1", time.Second).Supports(hmsstream.EventAlterDatabase) {
		t.Fatal("ALTER_DATABASE is not supported")
	}
	for _, eventType := range []hmsstream.EventType{
		hmsstream.EventCreateFunction, hmsstream.EventAddPrimaryKey, hmsstream.EventUpdateTableStat,
	} {
		if NewReplayer("127.0.0.1:1", time.Second).Supports(eventType) {
			t.Fatalf("%s unexpectedly supported", eventType)
		}
	}
}
