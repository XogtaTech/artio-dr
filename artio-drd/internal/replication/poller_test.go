package replication

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/hdfsclient"
	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

type editsSource struct {
	response *hdfs.InotifyEdits
	calls    int
}

func (source *editsSource) GetEditsFromTxID(int64) (*hdfs.InotifyEdits, error) {
	source.calls++
	return source.response, nil
}

type memoryState struct {
	watermarks zkstate.Watermarks
	writes     int
	role       string
	connected  bool
}

func (state *memoryState) Connected() bool {
	if !state.connected && state.role != "" {
		return false
	}
	return true
}
func (state *memoryState) Role() string { return state.role }
func (state *memoryState) ReadWatermarks() (zkstate.Watermarks, error) {
	return state.watermarks, nil
}
func (state *memoryState) UpdateHDFSWatermark(txID int64, updatedAt time.Time) error {
	state.watermarks.LastHDFSTxID = txID
	state.watermarks.UpdatedAt = updatedAt
	state.writes++
	return nil
}

type batchHandler struct {
	err     error
	batches []hdfsclient.EventBatch
}

func (handler *batchHandler) Handle(_ context.Context, batch hdfsclient.EventBatch) error {
	handler.batches = append(handler.batches, batch)
	return handler.err
}

func TestPollOnceCheckpointsLastEditAfterHandlingBatches(t *testing.T) {
	source := &editsSource{response: &hdfs.InotifyEdits{
		FirstTxID: 11,
		LastTxID:  13,
		Batches:   []hdfs.InotifyEventBatch{{TxID: 11}},
	}}
	state := &memoryState{watermarks: zkstate.Watermarks{LastHDFSTxID: 10, LastHMSEventID: 4}, role: "ACTIVE", connected: true}
	handler := &batchHandler{}
	now := time.Date(2026, 8, 1, 13, 0, 0, 0, time.UTC)
	poller := Poller{Source: source, State: state, Handler: handler}

	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks, func() time.Time { return now }); err != nil {
		t.Fatal(err)
	}
	if len(handler.batches) != 1 || state.watermarks.LastHDFSTxID != 13 || state.writes != 1 {
		t.Fatalf("handler=%d watermark=%d writes=%d", len(handler.batches), state.watermarks.LastHDFSTxID, state.writes)
	}
	if state.watermarks.LastHMSEventID != 4 || !state.watermarks.UpdatedAt.Equal(now) {
		t.Fatalf("unrelated watermark changed: %#v", state.watermarks)
	}
}

func TestPollOnceDoesNotCheckpointFailedBatch(t *testing.T) {
	source := &editsSource{response: &hdfs.InotifyEdits{FirstTxID: 11, LastTxID: 11, Batches: []hdfs.InotifyEventBatch{{TxID: 11}}}}
	state := &memoryState{watermarks: zkstate.Watermarks{LastHDFSTxID: 10}, role: "ACTIVE", connected: true}
	poller := Poller{Source: source, State: state, Handler: &batchHandler{err: errors.New("sink unavailable")}}

	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks, time.Now); err == nil {
		t.Fatal("expected handler failure")
	}
	if state.writes != 0 || state.watermarks.LastHDFSTxID != 10 {
		t.Fatalf("failed transaction was checkpointed: %#v", state.watermarks)
	}
}

func TestPollOnceDoesNotCheckpointAfterLeadershipLoss(t *testing.T) {
	source := &editsSource{response: &hdfs.InotifyEdits{FirstTxID: 11, LastTxID: 11, Batches: []hdfs.InotifyEventBatch{{TxID: 11}}}}
	state := &memoryState{watermarks: zkstate.Watermarks{LastHDFSTxID: 10}, role: "ACTIVE", connected: true}
	handler := &leadershipLosingHandler{state: state}
	poller := Poller{Source: source, State: state, Handler: handler}

	watermarks := state.watermarks
	err := poller.pollOnce(context.Background(), &watermarks, time.Now)
	if !errors.Is(err, ErrLeadershipLost) {
		t.Fatalf("error = %v, want leadership loss", err)
	}
	if state.writes != 0 {
		t.Fatal("watermark advanced after leadership loss")
	}
}

type leadershipLosingHandler struct {
	state *memoryState
}

func (handler *leadershipLosingHandler) Handle(context.Context, hdfsclient.EventBatch) error {
	handler.state.connected = false
	return nil
}

func TestRunRequiresSeedHandoffWatermark(t *testing.T) {
	poller := Poller{
		Source:       &editsSource{},
		State:        &memoryState{watermarks: zkstate.Watermarks{LastHDFSTxID: -1}, role: "ACTIVE"},
		Handler:      &batchHandler{},
		PollInterval: time.Second,
	}

	err := poller.Run(context.Background())
	if !errors.Is(err, ErrUninitializedWatermark) {
		t.Fatalf("error = %v, want uninitialized watermark", err)
	}
}

// bufferedRecorder is a BufferedHandler that records what it is asked to
// apply, so a test can assert on the operations that actually crossed rather
// than on the events that were read.
type bufferedRecorder struct {
	prepared []Operation
	applied  []Operation
	err      error
}

func (h *bufferedRecorder) Handle(context.Context, hdfsclient.EventBatch) error { return nil }

func (h *bufferedRecorder) Prepare(batch hdfsclient.EventBatch) ([]Operation, error) {
	// The batch's txid stands in for a translated operation; decoding real
	// inotify payloads is exercised elsewhere.
	out := h.prepared
	h.prepared = nil
	for i := range out {
		out[i].TxID = batch.TxID
	}
	return out, nil
}

func (h *bufferedRecorder) Execute(_ context.Context, operations []Operation) error {
	if h.err != nil {
		return h.err
	}
	h.applied = append(h.applied, operations...)
	return nil
}

// With a buffer configured, work is held rather than applied, and the
// CHECKPOINT stays behind it — the read position may run ahead, but the
// persisted watermark must not claim buffered work has crossed.
func TestBufferedPollHoldsWorkAndCheckpointsBehindIt(t *testing.T) {
	source := &editsSource{response: &hdfs.InotifyEdits{
		FirstTxID: 11, LastTxID: 11,
		Batches: []hdfs.InotifyEventBatch{{TxID: 11}},
	}}
	state := &memoryState{
		watermarks: zkstate.Watermarks{LastHDFSTxID: 10},
		role:       "ACTIVE", connected: true,
	}
	clock := time.Date(2026, 8, 1, 13, 0, 0, 0, time.UTC)
	handler := &bufferedRecorder{prepared: []Operation{
		{Kind: OperationCopy, SourcePath: "/warehouse/a"},
	}}
	buffer := &DelayBuffer{Window: 5 * time.Minute, Now: func() time.Time { return clock }}
	poller := Poller{Source: source, State: state, Handler: handler, Buffer: buffer}

	watermarks := state.watermarks
	if err := poller.pollOnce(context.Background(), &watermarks, func() time.Time { return clock }); err != nil {
		t.Fatal(err)
	}
	if len(handler.applied) != 0 {
		t.Fatalf("work was applied before its window closed: %v", handler.applied)
	}
	if state.watermarks.LastHDFSTxID != 10 {
		t.Fatalf("checkpoint = %d while txid 11 is buffered, want 10",
			state.watermarks.LastHDFSTxID)
	}
	if watermarks.LastHDFSTxID != 11 {
		t.Fatalf("read position = %d, want 11 so the next poll does not re-read",
			watermarks.LastHDFSTxID)
	}

	// Once the window closes, a pass with no new edits still drains it.
	clock = clock.Add(6 * time.Minute)
	source.response = &hdfs.InotifyEdits{FirstTxID: 12, LastTxID: 12,
		Batches: []hdfs.InotifyEventBatch{}}
	if err := poller.pollOnce(context.Background(), &watermarks, func() time.Time { return clock }); err != nil {
		t.Fatal(err)
	}
	if len(handler.applied) != 1 || handler.applied[0].SourcePath != "/warehouse/a" {
		t.Fatalf("matured work did not apply: %v", handler.applied)
	}
	if state.watermarks.LastHDFSTxID != 12 {
		t.Fatalf("checkpoint after draining = %d, want 12", state.watermarks.LastHDFSTxID)
	}
}
