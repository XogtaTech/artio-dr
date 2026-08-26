package replication

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/hdfsclient"
	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

var ErrUninitializedWatermark = errors.New("HDFS watermark is uninitialized; complete seed handoff before continuous replication")
var ErrLeadershipLost = errors.New("active HDFS replication leadership was lost")

type State interface {
	Connected() bool
	Role() string
	ReadWatermarks() (zkstate.Watermarks, error)
	UpdateHDFSWatermark(int64, time.Time) error
}

type BatchHandler interface {
	Handle(context.Context, hdfsclient.EventBatch) error
}

// BufferedHandler is a BatchHandler that can also split translation from
// application, which is what the delay buffer needs: it holds operations, not
// raw events, so that coalescing can reason about paths and kinds.
type BufferedHandler interface {
	BatchHandler
	Prepare(hdfsclient.EventBatch) ([]Operation, error)
	Execute(context.Context, []Operation) error
}

type Poller struct {
	Source       hdfsclient.EditsRPC
	State        State
	Handler      BatchHandler
	PollInterval time.Duration
	Now          func() time.Time
	Ready        func()

	// OnPoll fires after every successful poll pass on this node while it is
	// active — including passes that found no new edits. It is how the HMS
	// ordering gate learns that the data plane is current: an idle cluster
	// must keep reporting current, which a watermark timestamp alone cannot
	// do, since idle watermarks legitimately go stale.
	OnPoll func()

	// Observer receives batch and lag signals for the metrics endpoint.
	// Optional.
	Observer Observer

	// Buffer holds operations for a window before they are applied, so that
	// state superseded inside the window never crosses the link. Nil applies
	// each batch as it is read.
	Buffer *DelayBuffer
}

func (poller Poller) Run(ctx context.Context) error {
	if poller.Source == nil || poller.State == nil || poller.Handler == nil {
		return errors.New("HDFS source, state, and batch handler are required")
	}
	if poller.PollInterval <= 0 {
		return errors.New("HDFS poll interval must be positive")
	}
	now := poller.Now
	if now == nil {
		now = time.Now
	}
	watermarks, err := poller.State.ReadWatermarks()
	if err != nil {
		return err
	}
	if watermarks.LastHDFSTxID < 0 {
		return ErrUninitializedWatermark
	}
	if poller.Ready != nil {
		poller.Ready()
	}

	ticker := time.NewTicker(poller.PollInterval)
	defer ticker.Stop()
	for {
		if poller.State.Connected() && poller.State.Role() == "ACTIVE" {
			if err := poller.pollOnce(ctx, &watermarks, now); err != nil {
				return err
			}
			if poller.OnPoll != nil {
				poller.OnPoll()
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

func (poller Poller) pollOnce(ctx context.Context, watermarks *zkstate.Watermarks, now func() time.Time) error {
	edits, err := hdfsclient.FetchAfter(poller.Source, watermarks.LastHDFSTxID)
	if err != nil {
		return fmt.Errorf("poll HDFS edits after txid %d: %w", watermarks.LastHDFSTxID, err)
	}
	watcher := observe(poller.Observer)
	for _, batch := range edits.Batches {
		if !poller.active() {
			return ErrLeadershipLost
		}
		started := now()
		if err := poller.handleBatch(ctx, batch); err != nil {
			watcher.BatchApplied("FAILED", now().Sub(started))
			return fmt.Errorf("handle HDFS transaction %d: %w", batch.TxID, err)
		}
		watcher.BatchApplied("OK", now().Sub(started))
	}
	// Drained every pass, not only when edits arrive: work admitted earlier
	// matures on a quiet cluster too, and nothing else would release it.
	if err := poller.drain(ctx); err != nil {
		return err
	}
	// Reached only when every batch applied. This says the poller is working,
	// not that the daemon is level with the primary — a pass that applies a
	// chunk of a large backlog also lands here.
	watcher.CaughtUp(now())
	// Hadoop's DFSInotifyEventInputStream.getTxidsBehindEstimate: syncTxid
	// minus the last txid read, with 0 meaning the NameNode did not supply
	// one. Reported verbatim — interpreting it is the metric's job.
	if edits.SyncTxID == 0 {
		watcher.TxidsBehind(-1)
	} else {
		watcher.TxidsBehind(edits.SyncTxID - edits.LastTxID)
	}
	if edits.LastTxID <= watermarks.LastHDFSTxID {
		return nil
	}
	// The read position moves to what was read; the CHECKPOINT moves only to
	// what has reached the target. With a buffer these differ, and the
	// difference is the point: persisting the read position would declare
	// buffered work replicated, and a crash would drop it silently. Resuming
	// from the checkpoint re-reads a little, which the sinks already tolerate.
	watermarks.LastHDFSTxID = edits.LastTxID
	watermarks.UpdatedAt = now().UTC()
	checkpoint := edits.LastTxID
	if poller.Buffer != nil {
		if limit, constrained := poller.Buffer.CheckpointLimit(); constrained && limit < checkpoint {
			checkpoint = limit
		}
	}
	if !poller.active() {
		return ErrLeadershipLost
	}
	if err := poller.State.UpdateHDFSWatermark(checkpoint, watermarks.UpdatedAt); err != nil {
		return err
	}
	return nil
}

// handleBatch applies a batch, or admits it to the buffer when one is set.
func (poller Poller) handleBatch(ctx context.Context, batch hdfsclient.EventBatch) error {
	buffered, ok := poller.Handler.(BufferedHandler)
	if poller.Buffer == nil || !ok {
		return poller.Handler.Handle(ctx, batch)
	}
	operations, err := buffered.Prepare(batch)
	if err != nil {
		return err
	}
	poller.Buffer.Add(operations)
	return nil
}

// drain applies whatever the buffer has matured and confirms it, which is what
// lets the checkpoint move.
func (poller Poller) drain(ctx context.Context) error {
	buffered, ok := poller.Handler.(BufferedHandler)
	if poller.Buffer == nil || !ok {
		return nil
	}
	matured := poller.Buffer.Mature()
	if len(matured) == 0 {
		return nil
	}
	if err := buffered.Execute(ctx, matured); err != nil {
		return fmt.Errorf("apply matured operations: %w", err)
	}
	highest := matured[0].TxID
	for _, operation := range matured[1:] {
		if operation.TxID > highest {
			highest = operation.TxID
		}
	}
	poller.Buffer.Applied(highest)
	return nil
}

func (poller Poller) active() bool {
	return poller.State.Connected() && poller.State.Role() == "ACTIVE"
}
