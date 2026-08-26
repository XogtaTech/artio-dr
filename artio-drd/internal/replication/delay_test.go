package replication

import (
	"testing"
	"time"
)

func buffered(window time.Duration, clock *time.Time) *DelayBuffer {
	return &DelayBuffer{Window: window, Now: func() time.Time { return *clock }}
}

func kinds(operations []Operation) []string {
	out := make([]string, 0, len(operations))
	for _, operation := range operations {
		out = append(out, string(operation.Kind)+" "+operation.SourcePath)
	}
	return out
}

// The case the window exists for. `hdfs dfs -put` and DistCp write to a
// `._COPYING_` staging name and rename on completion, so replicating the
// staging file spends the bandwidth of the whole file on a path that will
// never exist on DR — and by dispatch time the source has usually gone.
func TestStagingCopyIsDroppedWhenItIsRenamedAway(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(5*time.Minute, &clock)

	buffer.Add([]Operation{{TxID: 1, Kind: OperationCopy,
		SourcePath: "/warehouse/orders/part-0.dat._COPYING_", FileSize: 1 << 30}})
	buffer.Add([]Operation{{TxID: 2, Kind: OperationRename,
		SourcePath: "/warehouse/orders/part-0.dat._COPYING_",
		DestPath:   "/warehouse/orders/part-0.dat"}})

	clock = clock.Add(6 * time.Minute)
	matured := buffer.Mature()
	if got := kinds(matured); len(got) != 1 || got[0] != "RENAME /warehouse/orders/part-0.dat._COPYING_" {
		t.Fatalf("the staging copy should have been dropped, got %v", got)
	}
}

// A file written across several transactions crosses once, in its final state.
func TestRepeatedCopiesOfOnePathCollapse(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(time.Minute, &clock)

	for tx := int64(1); tx <= 4; tx++ {
		buffer.Add([]Operation{{TxID: tx, Kind: OperationCopy,
			SourcePath: "/warehouse/a.parq", FileSize: tx * 1000}})
	}
	clock = clock.Add(2 * time.Minute)

	matured := buffer.Mature()
	if len(matured) != 1 {
		t.Fatalf("expected one copy, got %v", kinds(matured))
	}
	if matured[0].TxID != 4 || matured[0].FileSize != 4000 {
		t.Fatalf("the surviving copy should be the last: %+v", matured[0])
	}
}

// A file written and dropped inside the window costs no bandwidth: the copy is
// cancelled. The delete survives on purpose — the target may hold an older
// version of the same path from a previous window, and dropping the delete
// would leave it there after the primary removed it.
func TestCopyCancelledByDeleteButTheDeleteSurvives(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(time.Minute, &clock)

	buffer.Add([]Operation{{TxID: 1, Kind: OperationCopy,
		SourcePath: "/warehouse/tmp.dat", FileSize: 1 << 30}})
	buffer.Add([]Operation{{TxID: 2, Kind: OperationDelete, SourcePath: "/warehouse/tmp.dat"}})

	clock = clock.Add(2 * time.Minute)
	matured := buffer.Mature()
	if got := kinds(matured); len(got) != 1 || got[0] != "DELETE /warehouse/tmp.dat" {
		t.Fatalf("expected the delete alone, got %v", got)
	}
}

// Coalescing must never reorder. Operations on different paths are untouched,
// and what survives stays in transaction order.
func TestMaturedOperationsKeepTransactionOrder(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(time.Minute, &clock)

	buffer.Add([]Operation{
		{TxID: 3, Kind: OperationCopy, SourcePath: "/warehouse/c"},
		{TxID: 1, Kind: OperationCopy, SourcePath: "/warehouse/a"},
		{TxID: 2, Kind: OperationCopy, SourcePath: "/warehouse/b"},
	})
	clock = clock.Add(2 * time.Minute)

	matured := buffer.Mature()
	if len(matured) != 3 {
		t.Fatalf("nothing should have coalesced: %v", kinds(matured))
	}
	for i, want := range []int64{1, 2, 3} {
		if matured[i].TxID != want {
			t.Fatalf("out of order at %d: %v", i, kinds(matured))
		}
	}
}

// Nothing leaves before its window closes.
func TestOperationsWaitOutTheWindow(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(5*time.Minute, &clock)
	buffer.Add([]Operation{{TxID: 1, Kind: OperationCopy, SourcePath: "/warehouse/a"}})

	clock = clock.Add(4 * time.Minute)
	if matured := buffer.Mature(); len(matured) != 0 {
		t.Fatalf("released early: %v", kinds(matured))
	}
	clock = clock.Add(2 * time.Minute)
	if matured := buffer.Mature(); len(matured) != 1 {
		t.Fatalf("should have matured: %v", kinds(matured))
	}
}

// The checkpoint must never pass an operation still waiting. If it did, a
// crash would lose that operation for good: the watermark would claim it was
// replicated and nothing would re-read it.
func TestCheckpointNeverPassesAWaitingOperation(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(5*time.Minute, &clock)

	buffer.Add([]Operation{{TxID: 10, Kind: OperationCopy, SourcePath: "/warehouse/a"}})
	buffer.Add([]Operation{{TxID: 11, Kind: OperationCopy, SourcePath: "/warehouse/b"}})

	// Both waiting: the ceiling is behind the oldest of them.
	if limit, constrained := buffer.CheckpointLimit(); !constrained || limit != 9 {
		t.Fatalf("limit = %d constrained = %v with txids 10 and 11 waiting, want 9 true",
			limit, constrained)
	}

	clock = clock.Add(6 * time.Minute)
	matured := buffer.Mature()
	if len(matured) != 2 {
		t.Fatalf("expected both to mature, got %v", kinds(matured))
	}
	// Applied through 11, nothing left waiting: the buffer stops constraining.
	buffer.Applied(11)
	if _, constrained := buffer.CheckpointLimit(); constrained {
		t.Fatal("the buffer still constrains the checkpoint with nothing outstanding")
	}
}

// A transaction read but entirely coalesced away still has to be
// checkpointable, or the watermark would stick behind work that no longer
// exists and the daemon would re-read it forever.
func TestCheckpointAdvancesPastFullyCoalescedTransactions(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(time.Minute, &clock)

	buffer.Add([]Operation{{TxID: 1, Kind: OperationCopy, SourcePath: "/warehouse/x"}})
	buffer.Add([]Operation{{TxID: 2, Kind: OperationCopy, SourcePath: "/warehouse/x"}})

	clock = clock.Add(2 * time.Minute)
	matured := buffer.Mature()
	if len(matured) != 1 {
		t.Fatalf("expected one surviving copy, got %v", kinds(matured))
	}
	buffer.Applied(matured[0].TxID)
	if _, constrained := buffer.CheckpointLimit(); constrained {
		t.Fatal("txid 1 coalesced away and must not hold the checkpoint back")
	}
}

// Lag is the age of the oldest thing still waiting, and returns to zero when
// the buffer drains rather than ageing on.
func TestOldestPendingAgeIsTheLag(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(5*time.Minute, &clock)

	if buffer.OldestPendingAge() != 0 {
		t.Fatal("an empty buffer is not behind")
	}
	buffer.Add([]Operation{{TxID: 1, Kind: OperationCopy, SourcePath: "/warehouse/a"}})
	clock = clock.Add(90 * time.Second)
	if got := buffer.OldestPendingAge(); got != 90*time.Second {
		t.Fatalf("age = %s, want 90s", got)
	}

	clock = clock.Add(4 * time.Minute)
	buffer.Mature()
	if got := buffer.OldestPendingAge(); got != 0 {
		t.Fatalf("age after draining = %s, want 0", got)
	}
	clock = clock.Add(time.Hour)
	if got := buffer.OldestPendingAge(); got != 0 {
		t.Fatalf("an idle buffer drifted to %s", got)
	}
}

// The window between maturing and applying is where a crash would lose work,
// so the checkpoint has to stay behind operations that are out of the buffer
// but not yet confirmed at the target.
func TestCheckpointWaitsForMaturedWorkToBeConfirmed(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(time.Minute, &clock)

	buffer.Add([]Operation{{TxID: 7, Kind: OperationCopy, SourcePath: "/warehouse/a"}})
	clock = clock.Add(2 * time.Minute)

	matured := buffer.Mature()
	if len(matured) != 1 {
		t.Fatalf("expected one matured operation, got %v", kinds(matured))
	}
	// Handed out, not yet applied: the ceiling must still hold it back.
	if limit, constrained := buffer.CheckpointLimit(); !constrained || limit != 6 {
		t.Fatalf("limit = %d constrained = %v while txid 7 is in flight, want 6 true",
			limit, constrained)
	}
	buffer.Applied(7)
	if _, constrained := buffer.CheckpointLimit(); constrained {
		t.Fatal("a confirmed operation still constrains the checkpoint")
	}
}

// Applying nothing must not move the checkpoint either, or a sink that failed
// every operation would still look like progress.
func TestFailedApplyLeavesTheCheckpointBehind(t *testing.T) {
	clock := time.Unix(1000, 0)
	buffer := buffered(time.Minute, &clock)
	buffer.Add([]Operation{{TxID: 5, Kind: OperationCopy, SourcePath: "/warehouse/a"}})
	clock = clock.Add(2 * time.Minute)
	buffer.Mature()

	// The caller applies nothing and confirms nothing.
	if limit, constrained := buffer.CheckpointLimit(); !constrained || limit != 4 {
		t.Fatalf("limit = %d constrained = %v after a failed apply, want 4 true",
			limit, constrained)
	}
}
