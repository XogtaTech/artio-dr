package hdfsclient

import (
	"errors"
	"testing"

	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

type fakeEditsRPC struct {
	requested int64
	edits     *hdfs.InotifyEdits
	err       error
}

func (fake *fakeEditsRPC) GetEditsFromTxID(txID int64) (*hdfs.InotifyEdits, error) {
	fake.requested = txID
	return fake.edits, fake.err
}

func TestFetchAfterResumesHistoricalStream(t *testing.T) {
	fake := &fakeEditsRPC{edits: &hdfs.InotifyEdits{
		FirstTxID: 42,
		LastTxID:  44,
		SyncTxID:  50,
		Batches: []hdfs.InotifyEventBatch{{
			TxID:   43,
			Events: []hdfs.InotifyEvent{{Type: 3, Contents: []byte("rename")}},
		}},
	}}

	edits, err := FetchAfter(fake, 41)
	if err != nil {
		t.Fatal(err)
	}
	if fake.requested != 42 {
		t.Fatalf("requested txid %d, want 42", fake.requested)
	}
	if edits.LastTxID != 44 || edits.SyncTxID != 50 {
		t.Fatalf("unexpected txid range: %+v", edits)
	}
	if got := string(edits.Batches[0].Events[0].Contents); got != "rename" {
		t.Fatalf("event contents %q, want rename", got)
	}
}

func TestFetchAfterAllowsCaughtUpPoll(t *testing.T) {
	fake := &fakeEditsRPC{edits: &hdfs.InotifyEdits{FirstTxID: -1, LastTxID: -1, SyncTxID: 70}}
	edits, err := FetchAfter(fake, 70)
	if err != nil {
		t.Fatal(err)
	}
	if edits.LastTxID != -1 || len(edits.Batches) != 0 {
		t.Fatalf("unexpected caught-up response: %+v", edits)
	}
}

func TestFetchAfterDetectsRetentionGap(t *testing.T) {
	fake := &fakeEditsRPC{edits: &hdfs.InotifyEdits{FirstTxID: 50, LastTxID: 55}}
	_, err := FetchAfter(fake, 41)
	var missing *MissingEventsError
	if !errors.As(err, &missing) {
		t.Fatalf("error %v, want MissingEventsError", err)
	}
	if missing.ExpectedTxID != 42 || missing.ActualTxID != 50 {
		t.Fatalf("unexpected missing range: %+v", missing)
	}
}

func TestFetchAfterPropagatesNameNodeFailure(t *testing.T) {
	want := errors.New("standby")
	_, err := FetchAfter(&fakeEditsRPC{err: want}, 41)
	if !errors.Is(err, want) {
		t.Fatalf("error %v, want %v", err, want)
	}
}
