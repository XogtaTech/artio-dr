package zkstate

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/go-zookeeper/zk"
)

// TestLiveEnsemble runs the client against a real ZooKeeper named by
// ARTIO_ZK_ADDR (CI's ZooKeeper compatibility job starts the release
// Cloudera Base on premises 7.3.1 SP3 ships, 3.8.1); without it the test skips. Two daemons
// elect one leader, the leader's watermarks are read back by the other,
// leadership passes when the leader leaves, and a digest-authenticated
// session's nodes are closed to an unauthenticated one.
func TestLiveEnsemble(t *testing.T) {
	addr := os.Getenv("ARTIO_ZK_ADDR")
	if addr == "" {
		t.Skip("ARTIO_ZK_ADDR not set")
	}
	// Its own root: the digest ACL lands on every node the session creates,
	// parents included, and other clients share this ensemble.
	namespace := fmt.Sprintf("/artio-live-%d/dr", time.Now().UnixNano())
	ctx := context.Background()
	connect := func(auth ...string) *Client {
		t.Helper()
		c, err := Connect(ctx, addr, namespace, 10*time.Second, 10*time.Second, auth...)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		return c
	}
	waitRole := func(c *Client, want string) {
		t.Helper()
		deadline := time.Now().Add(15 * time.Second)
		for time.Now().Before(deadline) {
			if c.Role() == want {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("role %q, want %q", c.Role(), want)
	}

	first := connect("artio:s3cret")
	waitRole(first, "ACTIVE")
	second := connect("artio:s3cret")
	defer second.Close()
	waitRole(second, "PASSIVE")

	if err := first.WriteWatermarks(Watermarks{LastHDFSTxID: 41, LastHMSEventID: 7, UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if err := first.UpdateHDFSWatermark(42, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	got, err := second.ReadWatermarks()
	if err != nil {
		t.Fatal(err)
	}
	if got.LastHDFSTxID != 42 || got.LastHMSEventID != 7 {
		t.Fatalf("watermarks read back %+v", got)
	}

	// Two clients — two daemons, two sessions — each advancing its own stream
	// of the one record at once. Each update is a compare-and-set on the
	// znode's version; a read-then-write would let one client's stale read
	// put the other stream back.
	const advances = 200
	var group sync.WaitGroup
	errs := make(chan error, 2)
	for _, advance := range []func(int64) error{
		func(i int64) error { return first.UpdateHDFSWatermark(42+i, time.Now().UTC()) },
		func(i int64) error { return second.UpdateHMSWatermark(7+i, time.Now().UTC()) },
	} {
		group.Add(1)
		go func(advance func(int64) error) {
			defer group.Done()
			for i := int64(1); i <= advances; i++ {
				if err := advance(i); err != nil {
					errs <- err
					return
				}
			}
		}(advance)
	}
	group.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent watermark update: %v", err)
	}
	for _, c := range []*Client{first, second} {
		got, err := c.ReadWatermarks()
		if err != nil {
			t.Fatal(err)
		}
		if got.LastHDFSTxID != 42+advances || got.LastHMSEventID != 7+advances {
			t.Fatalf("after concurrent updates from two clients: %+v, want HDFS %d and HMS %d",
				got, 42+advances, 7+advances)
		}
	}

	// Digest ACL: an unauthenticated session cannot rewrite the checkpoint.
	anonymous, _, err := zk.Connect([]string{addr}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer anonymous.Close()
	if _, err := anonymous.Set(namespace+"/"+watermarkPath, []byte("{}"), -1); err != zk.ErrNoAuth {
		t.Fatalf("unauthenticated write: %v, want %v", err, zk.ErrNoAuth)
	}

	// An operator command opens a session without standing for election, and
	// its document writes are read back by the daemons.
	operator, err := Open(ctx, addr, namespace, 10*time.Second, 10*time.Second, "artio:s3cret")
	if err != nil {
		t.Fatal(err)
	}
	defer operator.Close()
	inspector, _, err := zk.Connect([]string{addr}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer inspector.Close()
	if err := inspector.AddAuth("digest", []byte("artio:s3cret")); err != nil {
		t.Fatal(err)
	}
	candidates, _, err := inspector.Children(namespace + "/" + electionPath)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 2 || operator.Role() != "PASSIVE" {
		t.Fatalf("operator session joined the election: candidates %v, role %s", candidates, operator.Role())
	}
	for i := 0; i < 2; i++ {
		if err := operator.UpdateDocument("readiness/waivers", func(current []byte) ([]byte, error) {
			return append(current, 'x'), nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if doc, err := second.ReadDocument("readiness/waivers"); err != nil || string(doc) != "xx" {
		t.Fatalf("document read back %q, %v", doc, err)
	}
	if doc, err := second.ReadDocument("readiness/absent"); err != nil || doc != nil {
		t.Fatalf("absent document %q, %v", doc, err)
	}

	first.Close()
	waitRole(second, "ACTIVE")
	t.Logf("ZooKeeper %s: election, watermarks, digest ACL, operator documents and failover verified", addr)
}
