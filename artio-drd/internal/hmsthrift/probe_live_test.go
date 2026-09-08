package hmsthrift

import (
	"context"
	"os"
	"testing"
	"time"
)

// Does our own Thrift client reach a metastore?
//
//	SNOOK_HMS_ADDR=127.0.0.1:9083 go test ./internal/hmsthrift/ -run LiveMetastore -v
//
// This exists because of what it settled. Adding Hive as a catalog kind to the
// ETL engine failed with EOF on the first call, and the obvious suspect was
// the dependency's Thrift client. Pointing *this* client — the one that has
// talked to real metastores in anger — at the same container produced the
// identical EOF, which moved the fault off the library and onto the test bed:
// an x86 Hive image running under QEMU emulation on Apple Silicon.
//
// So the question "can we write Iceberg into Hive" is still open, and it is
// not answerable on this machine. Point this at a metastore that is not
// emulated and it answers in one run.
func TestLiveMetastoreAnswersOurClient(t *testing.T) {
	addr := os.Getenv("SNOOK_HMS_ADDR")
	if addr == "" {
		t.Skip("SNOOK_HMS_ADDR is not set")
	}
	c := NewClient(addr, 10*time.Second)
	defer c.Close()
	id, err := c.CurrentNotificationEventID(context.Background())
	t.Logf("CurrentNotificationEventID -> %d, err=%v", id, err)
	if err != nil {
		t.Fatalf("our client cannot reach it either: %v", err)
	}
}
