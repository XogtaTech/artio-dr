package replication

import (
	"sort"
	"sync"
	"time"
)

// DelayBuffer holds operations for a window before applying them.
//
// The window buys three things. It lets a file settle, so a path written in
// several transactions is copied once in its final state rather than once per
// transaction. It groups work, so a burst arrives at the target as a batch in
// transaction order. And it saves the link: intermediate state that is
// superseded before the window closes is dropped instead of copied, which
// matters most for the staging files every `hdfs dfs -put` and DistCp writes —
// a `._COPYING_` file is created, filled, and renamed away, and replicating it
// spends the bandwidth of the whole file on a path that will never exist on DR.
//
// Ordering is preserved per path. Operations only ever coalesce with earlier
// operations on the same path, and what survives keeps the position of the
// last operation that produced it, so a path's history stays sequential.
type DelayBuffer struct {
	// Window is how long an operation waits before it may be applied. Zero
	// applies immediately, which is the behaviour before this existed.
	Window time.Duration
	// Now is the clock, injectable for tests.
	Now func() time.Time

	mu      sync.Mutex
	pending []pendingOp
	// inFlight holds operations handed out by Mature but not yet confirmed
	// applied. They are out of the buffer's hands and not yet at the target,
	// so the checkpoint must stay behind them exactly as it does for pending
	// work — otherwise a failure between maturing and applying loses them.
	inFlight []pendingOp
}

type pendingOp struct {
	op       Operation
	arrived  time.Time
	sequence int64
}

func (buffer *DelayBuffer) now() time.Time {
	if buffer.Now != nil {
		return buffer.Now()
	}
	return time.Now()
}

// Add admits a transaction's operations, coalescing them against what is
// already waiting.
func (buffer *DelayBuffer) Add(operations []Operation) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()

	arrived := buffer.now()
	for _, operation := range operations {
		buffer.pending = buffer.coalesce(buffer.pending, operation)
		buffer.pending = append(buffer.pending, pendingOp{
			op:       operation,
			arrived:  arrived,
			sequence: int64(len(buffer.pending)),
		})
	}
}

// coalesce drops operations already waiting that the incoming one supersedes.
//
// Every rule here removes work that would otherwise be done and then undone.
// None of them reorder anything: an operation is only ever dropped against a
// LATER operation on the same path, so what remains is still in transaction
// order.
func (buffer *DelayBuffer) coalesce(pending []pendingOp, incoming Operation) []pendingOp {
	switch incoming.Kind {

	// A later copy of the same path replaces an earlier one: the file was
	// still being written, and only its final state needs to cross.
	case OperationCopy:
		return dropWhere(pending, func(waiting Operation) bool {
			return waiting.Kind == OperationCopy && waiting.SourcePath == incoming.SourcePath
		})

	// Deleting a path cancels a copy still waiting for it: those bytes would
	// cross only to be removed. A failed job's output written and dropped
	// inside the window costs nothing.
	//
	// The delete itself stays, and that is deliberate. It is tempting to drop
	// it too — if the copy never left, there is nothing on the target to
	// remove — but the target may hold an OLDER version of the same path from
	// a previous window, already applied. Dropping the delete would strand it
	// there after the primary had removed it, which is silent divergence. One
	// cheap no-op RPC is the price of not having to reason about how long ago
	// a path was last seen.
	case OperationDelete:
		return dropWhere(pending, func(waiting Operation) bool {
			return waiting.Kind == OperationCopy && waiting.SourcePath == incoming.SourcePath
		})

	// A rename moves the source away. Any copy still waiting for that source
	// is spending the whole file on a path that will not exist once the rename
	// lands, which is exactly what `hdfs dfs -put` does through its
	// `._COPYING_` staging name. The rename carries the content across
	// instead: HDFSSink already reads the destination when the source has
	// moved on, which is how a replayed rename works today.
	case OperationRename:
		return dropWhere(pending, func(waiting Operation) bool {
			return waiting.Kind == OperationCopy && waiting.SourcePath == incoming.SourcePath
		})
	}
	return pending
}

func dropWhere(pending []pendingOp, drop func(Operation) bool) []pendingOp {
	kept := pending[:0:0]
	for _, waiting := range pending {
		if drop(waiting.op) {
			continue
		}
		kept = append(kept, waiting)
	}
	return kept
}

// Mature removes and returns the operations whose window has closed, in
// transaction order.
func (buffer *DelayBuffer) Mature() []Operation {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()

	cutoff := buffer.now().Add(-buffer.Window)
	ready, held := []pendingOp{}, buffer.pending[:0:0]
	for _, waiting := range buffer.pending {
		if waiting.arrived.After(cutoff) {
			held = append(held, waiting)
			continue
		}
		ready = append(ready, waiting)
	}
	buffer.pending = held
	buffer.inFlight = append(buffer.inFlight, ready...)

	// Transaction order, with arrival order breaking ties so operations
	// admitted together keep the sequence the poller read them in.
	sort.SliceStable(ready, func(i, j int) bool {
		if ready[i].op.TxID != ready[j].op.TxID {
			return ready[i].op.TxID < ready[j].op.TxID
		}
		return ready[i].sequence < ready[j].sequence
	})

	operations := make([]Operation, 0, len(ready))
	for _, waiting := range ready {
		operations = append(operations, waiting.op)
	}
	return operations
}

// Applied records that everything matured up to and including txID reached the
// target, and reports the transaction the poller may safely checkpoint.
//
// The checkpoint cannot be the highest transaction read, which is what an
// unbuffered poller uses: an operation still waiting here has not crossed, and
// checkpointing past it would lose it entirely on a crash — the watermark
// would say replicated and nothing would ever re-read it. So the safe point is
// the lowest transaction still waiting, minus one, and only when nothing is
// waiting does it reach the highest transaction seen.
func (buffer *DelayBuffer) Applied(txID int64) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	remaining := buffer.inFlight[:0:0]
	for _, flying := range buffer.inFlight {
		if flying.op.TxID <= txID {
			continue
		}
		remaining = append(remaining, flying)
	}
	buffer.inFlight = remaining
}

// CheckpointLimit reports the highest transaction the caller may persist, and
// whether the buffer constrains it at all.
//
// It is a ceiling, not an answer: the buffer knows only about transactions
// that produced operations, so a transaction read with nothing to replicate
// never reaches it. The caller holds the read position and takes the lower of
// the two. Returning an absolute here would drag the checkpoint backwards
// every time a quiet transaction went by.
func (buffer *DelayBuffer) CheckpointLimit() (limit int64, constrained bool) {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()

	oldest, found := int64(0), false
	for _, waiting := range buffer.pending {
		if !found || waiting.op.TxID < oldest {
			oldest, found = waiting.op.TxID, true
		}
	}
	for _, flying := range buffer.inFlight {
		if !found || flying.op.TxID < oldest {
			oldest, found = flying.op.TxID, true
		}
	}
	if !found {
		// Nothing waiting and nothing in flight: a transaction whose
		// operations all coalesced away is as replicated as one that applied.
		return 0, false
	}
	return oldest - 1, true
}

// OldestPendingAge is how long the oldest waiting operation has been held, or
// zero when nothing is waiting. This is replication lag in the sense the Java
// tier means it: the age of the oldest event that has not reached the target.
func (buffer *DelayBuffer) OldestPendingAge() time.Duration {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	if len(buffer.pending) == 0 {
		return 0
	}
	oldest := buffer.pending[0].arrived
	for _, waiting := range buffer.pending[1:] {
		if waiting.arrived.Before(oldest) {
			oldest = waiting.arrived
		}
	}
	return buffer.now().Sub(oldest)
}

// Pending is how many operations are waiting.
func (buffer *DelayBuffer) Pending() int {
	buffer.mu.Lock()
	defer buffer.mu.Unlock()
	return len(buffer.pending)
}
