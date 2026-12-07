package hdfsclient

import (
	"errors"
	"fmt"
	"math"

	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

// New creates the HDFS client used by the continuous daemon. ClientOptions
// carries the existing colinmarc/hdfs Kerberos and SASL configuration.
func New(options hdfs.ClientOptions) (*hdfs.Client, error) {
	return hdfs.NewClient(options)
}

// Event is the serialized HDFS inotify event payload and its protocol type.
// Keeping the payload intact lets downstream translators evolve independently
// while the txid checkpoint contract remains stable.
type Event struct {
	Type     int32
	Contents []byte
}

// EventBatch groups all events emitted by one edit-log transaction.
type EventBatch struct {
	TxID   int64
	Events []Event
}

// Edits is one NameNode getEditsFromTxid response.
type Edits struct {
	Batches   []EventBatch
	FirstTxID int64
	LastTxID  int64
	SyncTxID  int64
}

// EditsRPC is the NameNode capability required by the CDC poller.
type EditsRPC interface {
	GetEditsFromTxID(txID int64) (*hdfs.InotifyEdits, error)
}

// MissingEventsError means the requested transaction is older than the first
// retained edit returned by the NameNode. Replication must halt and reseed.
type MissingEventsError struct {
	ExpectedTxID int64
	ActualTxID   int64
}

func (err *MissingEventsError) Error() string {
	return fmt.Sprintf("missing HDFS edits: expected txid %d, first retained txid is %d", err.ExpectedTxID, err.ActualTxID)
}

// FetchAfter resumes the edit stream immediately after lastReadTxID.
func FetchAfter(client EditsRPC, lastReadTxID int64) (Edits, error) {
	if client == nil {
		return Edits{}, errors.New("HDFS edits client is required")
	}
	if lastReadTxID < 0 || lastReadTxID == math.MaxInt64 {
		return Edits{}, fmt.Errorf("invalid last-read HDFS txid %d", lastReadTxID)
	}

	expectedTxID := lastReadTxID + 1
	raw, err := client.GetEditsFromTxID(expectedTxID)
	if err != nil {
		return Edits{}, err
	}
	if raw == nil {
		return Edits{}, errors.New("getEditsFromTxId returned no response")
	}
	if raw.LastTxID != -1 && raw.FirstTxID != expectedTxID {
		return Edits{}, &MissingEventsError{ExpectedTxID: expectedTxID, ActualTxID: raw.FirstTxID}
	}

	edits := Edits{
		FirstTxID: raw.FirstTxID,
		LastTxID:  raw.LastTxID,
		SyncTxID:  raw.SyncTxID,
		Batches:   make([]EventBatch, 0, len(raw.Batches)),
	}
	for _, rawBatch := range raw.Batches {
		batch := EventBatch{TxID: rawBatch.TxID, Events: make([]Event, 0, len(rawBatch.Events))}
		for _, rawEvent := range rawBatch.Events {
			batch.Events = append(batch.Events, Event{
				Type:     rawEvent.Type,
				Contents: append([]byte(nil), rawEvent.Contents...),
			})
		}
		edits.Batches = append(edits.Batches, batch)
	}
	return edits, nil
}
