package hmsstream

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

type memorySource struct {
	after         int64
	batchSize     int
	notifications []Notification
}

func (source *memorySource) GetNextNotifications(_ context.Context, after int64, batchSize int) ([]Notification, error) {
	source.after = after
	source.batchSize = batchSize
	return source.notifications, nil
}

type memoryState struct {
	watermarks zkstate.Watermarks
	connected  bool
	role       string
	writes     int
}

func (state *memoryState) Connected() bool { return state.connected }
func (state *memoryState) Role() string    { return state.role }
func (state *memoryState) ReadWatermarks() (zkstate.Watermarks, error) {
	return state.watermarks, nil
}
func (state *memoryState) UpdateHMSWatermark(eventID int64, updatedAt time.Time) error {
	state.watermarks.LastHMSEventID = eventID
	state.watermarks.UpdatedAt = updatedAt
	state.writes++
	return nil
}

type memorySink struct {
	events []Event
	err    error
}

func (sink *memorySink) Handle(_ context.Context, event Event) error {
	sink.events = append(sink.events, event)
	return sink.err
}

func TestPollOnceNormalizesAndCheckpointsContiguousBatch(t *testing.T) {
	source := &memorySource{notifications: []Notification{
		{EventID: 10, EventType: "CREATE_TABLE", Database: "sales", Table: "orders"},
		{EventID: 11, EventType: "future_event", Database: "sales", Table: "orders"},
	}}
	state := activeState(9, 42)
	sink := &memorySink{}
	now := time.Date(2026, 8, 1, 15, 0, 0, 0, time.UTC)
	poller := Poller{Source: source, State: state, Sink: sink, Now: func() time.Time { return now }}

	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks); err != nil {
		t.Fatal(err)
	}
	if source.after != 9 || source.batchSize != defaultBatchSize {
		t.Fatalf("poll args = (%d, %d)", source.after, source.batchSize)
	}
	if len(sink.events) != 2 || sink.events[0].Type != EventCreateTable || sink.events[1].Type != EventOther {
		t.Fatalf("normalized events = %#v", sink.events)
	}
	if state.watermarks.LastHMSEventID != 11 || state.watermarks.LastHDFSTxID != 42 || state.writes != 1 {
		t.Fatalf("watermarks = %#v, writes = %d", state.watermarks, state.writes)
	}
	if !state.watermarks.UpdatedAt.Equal(now) {
		t.Fatalf("updatedAt = %v", state.watermarks.UpdatedAt)
	}
}

func TestPollOnceRejectsNotificationGapWithoutCheckpoint(t *testing.T) {
	state := activeState(9, 42)
	poller := Poller{
		Source: &memorySource{notifications: []Notification{{EventID: 12}}},
		State:  state,
		Sink:   &memorySink{},
	}

	watermarks := state.watermarks
	err := poller.pollOnce(context.Background(), &watermarks)
	var gap NotificationGapError
	if !errors.As(err, &gap) || gap.Watermark != 9 || gap.FirstAvailableID != 12 {
		t.Fatalf("error = %#v", err)
	}
	if state.writes != 0 {
		t.Fatal("notification gap advanced watermark")
	}
}

func TestPollOnceSuppressesReplayedEvents(t *testing.T) {
	state := activeState(10, 42)
	sink := &memorySink{}
	poller := Poller{
		Source: &memorySource{notifications: []Notification{{EventID: 10}, {EventID: 11}}},
		State:  state,
		Sink:   sink,
	}

	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks); err != nil {
		t.Fatal(err)
	}
	if len(sink.events) != 1 || sink.events[0].EventID != 11 {
		t.Fatalf("events = %#v", sink.events)
	}
}

func TestPollOnceDoesNotCheckpointRejectedEvent(t *testing.T) {
	state := activeState(9, 42)
	poller := Poller{
		Source: &memorySource{notifications: []Notification{{EventID: 10}}},
		State:  state,
		Sink:   &memorySink{err: errors.New("metadata sink unavailable")},
	}

	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks); err == nil {
		t.Fatal("expected sink failure")
	}
	if state.writes != 0 || state.watermarks.LastHMSEventID != 9 {
		t.Fatalf("rejected event was checkpointed: %#v", state.watermarks)
	}
}

func TestPollOnceDoesNotCheckpointAfterLeadershipLoss(t *testing.T) {
	state := activeState(9, 42)
	sink := &leadershipLosingSink{state: state}
	poller := Poller{
		Source: &memorySource{notifications: []Notification{{EventID: 10}}},
		State:  state,
		Sink:   sink,
	}

	watermarks := state.watermarks
	err := poller.pollOnce(context.Background(), &watermarks)
	if !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("error = %v, want leadership loss", err)
	}
	if state.writes != 0 {
		t.Fatal("watermark advanced after leadership loss")
	}
}

func TestRunRequiresMetadataBootstrapWatermark(t *testing.T) {
	state := activeState(-1, 42)
	poller := Poller{
		Source:       &memorySource{},
		State:        state,
		Sink:         &memorySink{},
		PollInterval: time.Second,
	}

	err := poller.Run(context.Background())
	if !errors.Is(err, ErrUninitializedWatermark) {
		t.Fatalf("error = %v, want uninitialized watermark", err)
	}
}

type leadershipLosingSink struct {
	state *memoryState
}

func (sink *leadershipLosingSink) Handle(context.Context, Event) error {
	sink.state.connected = false
	return nil
}

func TestEventCorrelationKeyMatchesJavaContract(t *testing.T) {
	event := Normalize(Notification{Database: "sales", Table: "orders", PartitionSpec: "dt=2026-08-01"})
	if got := event.CorrelationKey(); got != "sales.orders/dt=2026-08-01" {
		t.Fatalf("correlation key = %q", got)
	}
}

func activeState(hmsEventID, hdfsTxID int64) *memoryState {
	return &memoryState{
		watermarks: zkstate.Watermarks{LastHMSEventID: hmsEventID, LastHDFSTxID: hdfsTxID},
		connected:  true,
		role:       "ACTIVE",
	}
}

func TestRunWaitsForDataCurrentGateBeforeReplaying(t *testing.T) {
	source := &memorySource{notifications: []Notification{
		{EventID: 10, EventType: "CREATE_TABLE", Database: "sales", Table: "orders"},
	}}
	state := activeState(9, 100)
	var applied atomic.Int32
	sink := sinkFunc(func(context.Context, Event) error {
		applied.Add(1)
		return nil
	})

	current := atomic.Bool{}
	readyFired := make(chan struct{})
	poller := Poller{
		Source:       source,
		State:        state,
		Sink:         sink,
		PollInterval: 5 * time.Millisecond,
		DataCurrent:  current.Load,
		Ready:        func() { close(readyFired) },
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	go func() { _ = poller.Run(ctx) }()

	select {
	case <-readyFired:
		t.Fatal("Ready fired while the data plane was stale")
	case <-time.After(50 * time.Millisecond):
	}
	if applied.Load() != 0 {
		t.Fatalf("replayed %d events while the gate was closed", applied.Load())
	}

	current.Store(true)
	select {
	case <-readyFired:
	case <-time.After(2 * time.Second):
		t.Fatal("Ready never fired after the gate opened")
	}
	if n := applied.Load(); n != 1 {
		t.Fatalf("replayed %d events after the gate opened, want 1", n)
	}
}

func TestRunDoesNotRequireGate(t *testing.T) {
	source := &memorySource{notifications: []Notification{
		{EventID: 10, EventType: "CREATE_TABLE", Database: "sales", Table: "orders"},
	}}
	state := activeState(9, 100)
	sink := &memorySink{}
	poller := Poller{
		Source:       source,
		State:        state,
		Sink:         sink,
		PollInterval: time.Millisecond,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if err := poller.Run(ctx); err != nil && !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("run without a gate: %v", err)
	}
	if len(sink.events) != 1 {
		t.Fatalf("replayed %d events without a gate, want 1", len(sink.events))
	}
}

type sinkFunc func(context.Context, Event) error

func (fn sinkFunc) Handle(ctx context.Context, event Event) error { return fn(ctx, event) }

// The readiness record of a batch must be durable before the watermark moves
// past it: a failed write fails the batch, which is read again.
func TestPollOnceDoesNotCheckpointWhenBeforeCheckpointFails(t *testing.T) {
	source := &memorySource{notifications: []Notification{{EventID: 10, EventType: "CREATE_FUNCTION", Database: "sales"}}}
	state := activeState(9, 42)
	calls := 0
	poller := Poller{Source: source, State: state, Sink: &memorySink{}, PollInterval: time.Millisecond,
		BeforeCheckpoint: func() error { calls++; return errors.New("ZooKeeper unavailable") }}
	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks); err == nil {
		t.Fatal("pollOnce succeeded with an unrecorded batch")
	}
	if calls != 1 || state.writes != 0 || state.watermarks.LastHMSEventID != 9 {
		t.Fatalf("calls %d, writes %d, watermark %d", calls, state.writes, state.watermarks.LastHMSEventID)
	}
	poller.BeforeCheckpoint = func() error { calls++; return nil }
	if err := poller.pollOnce(context.Background(), &watermarks); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || state.watermarks.LastHMSEventID != 10 {
		t.Fatalf("calls %d, watermark %d", calls, state.watermarks.LastHMSEventID)
	}
}
