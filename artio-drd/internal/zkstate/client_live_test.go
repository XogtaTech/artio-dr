package zkstate

import (
	"context"
	"fmt"
	"os"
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

	// Digest ACL: an unauthenticated session cannot rewrite the checkpoint.
	anonymous, _, err := zk.Connect([]string{addr}, 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer anonymous.Close()
	if _, err := anonymous.Set(namespace+"/"+watermarkPath, []byte("{}"), -1); err != zk.ErrNoAuth {
		t.Fatalf("unauthenticated write: %v, want %v", err, zk.ErrNoAuth)
	}

	first.Close()
	waitRole(second, "ACTIVE")
	t.Logf("ZooKeeper %s: election, watermarks, digest ACL and failover verified", addr)
}
