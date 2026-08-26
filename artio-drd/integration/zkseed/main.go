// Command zkseed initialises the HMS watermark so the Go tier can start
// without a Java-tier bootstrap.
//
// artio-drd refuses to poll the notification log while lastHmsEventId is
// negative, because replicating from zero against a metastore someone else
// already populated would silently diverge. Setting it to 0 declares the DR
// metastore empty and asks for every event from the first.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/zkstate"
)

func main() {
	connect := flag.String("zk", "localhost:2181", "ZooKeeper connect string")
	namespace := flag.String("namespace", "/artio/dr", "watermark namespace")
	eventID := flag.Int64("hms-event-id", 0, "value to write as lastHmsEventId")
	txID := flag.Int64("hdfs-tx-id", -2,
		"value to write as lastHdfsTxId; -1 marks it uninitialised so the engine "+
			"seeds afresh. Left alone by default.")
	flag.Parse()

	client, err := zkstate.Connect(context.Background(), *connect, *namespace,
		15*time.Second, 10*time.Second)
	if err != nil {
		fmt.Fprintln(os.Stderr, "zkseed:", err)
		os.Exit(1)
	}
	defer client.Close()

	current, err := client.ReadWatermarks()
	if err != nil {
		fmt.Fprintln(os.Stderr, "zkseed: read:", err)
		os.Exit(1)
	}
	fmt.Printf("before: hdfsTxId=%d hmsEventId=%d\n",
		current.LastHDFSTxID, current.LastHMSEventID)

	updated := current.WithHMS(*eventID, time.Now().UTC())
	if *txID != -2 {
		updated = updated.WithHDFS(*txID, time.Now().UTC())
	}
	if err := client.WriteWatermarks(updated); err != nil {
		fmt.Fprintln(os.Stderr, "zkseed: write:", err)
		os.Exit(1)
	}
	after, _ := client.ReadWatermarks()
	fmt.Printf("after:  hdfsTxId=%d hmsEventId=%d\n",
		after.LastHDFSTxID, after.LastHMSEventID)
}
