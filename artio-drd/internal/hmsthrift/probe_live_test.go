package hmsthrift

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"
)

// Does our own Thrift client reach a metastore?
//
//	ARTIO_HMS_ADDR=127.0.0.1:9083 go test ./internal/hmsthrift/ -run LiveMetastore -v
//
// This exists because of what it settled, and the answer took two turns.
//
// Adding Hive as a catalog kind to the ETL engine failed with EOF on the first
// call, and the obvious suspect was that engine's Thrift client. Pointing
// *this* client at the same container produced the identical EOF, which moved
// the fault off the library and onto the test bed. The reason turned out to be
// specific rather than "emulation is unreliable": apache/hive publishes no
// arm64 image, and under x86 emulation HotSpot's safepoint arming aborts the
// JVM while `schematool -initSchema` hangs, so that metastore never started.
// The open port was Docker's proxy accepting and closing.
//
// With the workarounds this harness already carried — Postgres rather than
// Derby, -XX:+UseMembar, the schema applied by psql — a metastore serves
// under emulation, both clients reach it, and the ETL engine now writes
// Iceberg tables through one. So an EOF here means a dead server, and it is
// worth checking the container's own log for "Starting Hive Metastore Server"
// before suspecting anything in this package.
//
// A metastore that answers with an application error is serving: the call
// reached it and came back decoded. CurrentNotificationEventID in particular
// needs DbNotificationListener configured, which a metastore stood up for
// plain catalog work will not have.
func TestLiveMetastoreAnswersOurClient(t *testing.T) {
	addr := os.Getenv("ARTIO_HMS_ADDR")
	if addr == "" {
		t.Skip("ARTIO_HMS_ADDR is not set")
	}
	c := NewClient(addr, 10*time.Second)
	defer c.Close()
	id, err := c.CurrentNotificationEventID(context.Background())
	t.Logf("CurrentNotificationEventID -> %d, err=%v", id, err)

	var app *AppError
	switch {
	case err == nil:
		// Serving, and the notification log is configured.
	case errors.As(err, &app):
		t.Logf("serving: the metastore decoded the call and refused it (%s). "+
			"Configure DbNotificationListener for the notification log itself.", app.Message)
	default:
		t.Fatalf("our client cannot reach it: %v", err)
	}
}
