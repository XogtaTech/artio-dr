package hdfs

import (
	"testing"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

func TestConvertInotifyEditsPreservesBatchesAndRange(t *testing.T) {
	edits, err := convertInotifyEdits(&hdfs.EventsListProto{
		FirstTxid: proto.Int64(42),
		LastTxid:  proto.Int64(44),
		SyncTxid:  proto.Int64(50),
		Batch: []*hdfs.EventBatchProto{{
			Txid: proto.Int64(43),
			Events: []*hdfs.EventProto{{
				Type:     hdfs.EventType_EVENT_RENAME.Enum(),
				Contents: []byte("rename"),
			}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if edits.FirstTxID != 42 || edits.LastTxID != 44 || edits.SyncTxID != 50 {
		t.Fatalf("unexpected txid range: %+v", edits)
	}
	if edits.Batches[0].TxID != 43 || string(edits.Batches[0].Events[0].Contents) != "rename" {
		t.Fatalf("unexpected batch: %+v", edits.Batches[0])
	}
}

func TestConvertInotifyEditsRejectsBatchOutsideRange(t *testing.T) {
	_, err := convertInotifyEdits(&hdfs.EventsListProto{
		FirstTxid: proto.Int64(42),
		LastTxid:  proto.Int64(44),
		SyncTxid:  proto.Int64(50),
		Batch:     []*hdfs.EventBatchProto{{Txid: proto.Int64(45)}},
	})
	if err == nil {
		t.Fatal("expected out-of-range txid error")
	}
}
