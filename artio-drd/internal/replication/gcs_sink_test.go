package replication

import (
	"bytes"
	"context"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only; random names for emulator buckets and containers, not secrets
	"net"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
)

// The sink over the native GCS client, against fake-gcs-server.
//
// As with the Azure suite, the layout assertions here deliberately duplicate
// the S3 ones. That duplication is the test: a restore tool has to be able to
// read a WORM archive without knowing which cloud produced it, so the keys must
// match exactly across all three backends.

const fakeGCSAddr = "127.0.0.1:4443"

func gcsSinkStore(t *testing.T, bucket string) *cloud.GCSClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fakeGCSAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("fake-gcs-server not reachable at %s — run: docker run -d -p 4443:4443 "+
			"fsouza/fake-gcs-server -scheme http -host 0.0.0.0 -port 4443 "+
			"-public-host %s", fakeGCSAddr, fakeGCSAddr)
	}
	conn.Close()

	client, err := cloud.NewGCSClient(cloud.GCSConfig{
		Bucket:    bucket,
		Endpoint:  "http://" + fakeGCSAddr,
		Auth:      cloud.GCSAuthNone,
		RetryBase: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateBucket(context.Background(), "artio-test"); err != nil {
		t.Fatalf("create bucket %s: %v", bucket, err)
	}
	return client
}

func gcsBody(t *testing.T, client *cloud.GCSClient, key string) (string, bool) {
	t.Helper()
	body, err := client.Get(context.Background(), key)
	if err != nil {
		return "", false
	}
	return string(body), true
}

func TestGCSSinkOverwriteMode(t *testing.T) {
	store := gcsSinkStore(t, "sink-overwrite-gcs")
	reader := mapReader{"/w/a.dat": "v1", "/w/b.dat": "b"}
	sink := &ObjectSink{
		Store: store, Reader: reader,
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
	}
	ctx := context.Background()

	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("copy: %v", err)
	}
	if body, ok := gcsBody(t, store, "w/w/a.dat"); !ok || body != "v1" {
		t.Fatalf("copied object = %q (%v), want v1", body, ok)
	}

	reader["/w/a.dat"] = "v2"
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if body, _ := gcsBody(t, store, "w/w/a.dat"); body != "v2" {
		t.Fatalf("object after overwrite = %q, want v2", body)
	}

	// Rename reads the destination from the primary — the source path is
	// already gone upstream by the time the event is applied.
	if err := sink.Apply(ctx, Operation{TxID: 3, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/b.dat"}); err != nil {
		t.Fatalf("seed for rename: %v", err)
	}
	delete(reader, "/w/b.dat")
	reader["/w/c.dat"] = "b"

	if err := sink.Apply(ctx, Operation{TxID: 4, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat", DestPath: "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if body, ok := gcsBody(t, store, "w/w/c.dat"); !ok || body != "b" {
		t.Fatalf("renamed object = %q (%v), want b", body, ok)
	}
	if _, ok := gcsBody(t, store, "w/w/b.dat"); ok {
		t.Fatal("rename left the source object behind")
	}

	if err := sink.Apply(ctx, Operation{TxID: 5, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := gcsBody(t, store, "w/w/c.dat"); ok {
		t.Fatal("object survived a delete")
	}
}

// The same keys the S3 and Azure WORM tests assert. Divergence here means a
// restore stops being portable across clouds.
func TestGCSSinkWORMLayoutMatchesTheOthers(t *testing.T) {
	store := gcsSinkStore(t, "sink-worm-gcs")
	reader := mapReader{"/w/a.dat": "v1"}
	sink := &ObjectSink{
		Store: store, Reader: reader,
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j", JournalKey: testJournalKey,
	}
	ctx := context.Background()
	src := "hdfs://nn:8020/w/a.dat"

	if err := sink.Apply(ctx, Operation{TxID: 10, Kind: OperationCopy, SourcePath: src}); err != nil {
		t.Fatalf("first copy: %v", err)
	}
	reader["/w/a.dat"] = "v2"
	if err := sink.Apply(ctx, Operation{TxID: 11, Kind: OperationCopy, SourcePath: src}); err != nil {
		t.Fatalf("second copy: %v", err)
	}

	if body, _ := gcsBody(t, store, "w/w/a.dat"); body != "v1" {
		t.Errorf("base object = %q, want the ORIGINAL v1", body)
	}
	if body, _ := gcsBody(t, store, "w/w/a.dat@g11"); body != "v2" {
		t.Errorf("generation object = %q, want v2", body)
	}

	if err := sink.Apply(ctx, Operation{TxID: 12, Kind: OperationDelete, SourcePath: src}); err != nil {
		t.Fatalf("worm delete: %v", err)
	}
	if _, ok := gcsBody(t, store, "w/w/a.dat"); !ok {
		t.Fatal("WORM delete removed the object")
	}
}

func TestGCSSinkJournalVerifiesAfterRoundTrip(t *testing.T) {
	store := gcsSinkStore(t, "sink-journal-gcs")
	sink := &ObjectSink{
		Store: store, Reader: mapReader{"/w/a.dat": "v1"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j", JournalKey: testJournalKey,
	}
	ctx := context.Background()

	for _, op := range []Operation{
		{TxID: 1, Kind: OperationCopy, SourcePath: "hdfs://nn:8020/w/a.dat"},
		{TxID: 2, Kind: OperationRename, SourcePath: "hdfs://nn:8020/w/a.dat",
			DestPath: "hdfs://nn:8020/w/b.dat"},
		{TxID: 3, Kind: OperationDelete, SourcePath: "hdfs://nn:8020/w/b.dat"},
	} {
		if err := sink.Apply(ctx, op); err != nil {
			t.Fatalf("apply %s: %v", op.Kind, err)
		}
	}
	journalKey, err := sink.FlushJournal(ctx)
	if err != nil {
		t.Fatalf("flush journal: %v", err)
	}
	if journalKey == "" {
		t.Fatal("FlushJournal reported no key for a journal with entries")
	}

	body, err := store.Get(ctx, journalKey)
	if err != nil {
		t.Fatalf("read journal %s: %v", journalKey, err)
	}
	name := journalKey[strings.LastIndex(journalKey, "/")+1:]
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	if len(lines) != 4 {
		t.Fatalf("journal has %d lines, want 3 entries and a seal", len(lines))
	}
	if err := verifyChain(name, lines); err != nil {
		t.Fatalf("journal written to GCS does not verify: %v", err)
	}

	tampered := append([]string(nil), lines...)
	tampered[1] = strings.Replace(tampered[1], `"op":"RENAME"`, `"op":"MKDIR"`, 1)
	if err := verifyChain(name, tampered); err == nil {
		t.Fatal("an edited journal line verified; the chain is not protecting anything")
	}
}

// A file past one chunk must go through the resumable path and land intact.
func TestGCSSinkStreamsLargeFile(t *testing.T) {
	store := gcsSinkStore(t, "sink-large-gcs")
	size := cloud.PartSize + 4096
	payload := make([]byte, size)
	rand.New(rand.NewSource(7)).Read(payload)

	sink := &ObjectSink{
		Store: store, Reader: bytesReader{"/w/big.dat": payload},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
	}
	ctx := context.Background()
	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/big.dat"}); err != nil {
		t.Fatalf("copy: %v", err)
	}

	got, err := store.Get(ctx, "w/w/big.dat")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("stored object differs from source: %d bytes back, %d written", len(got), size)
	}
}

// Directory operations against a real store, exercising the listing that makes
// the prefix semantics exact.
func TestGCSSinkDirectoryOperations(t *testing.T) {
	store := gcsSinkStore(t, "sink-dirs-gcs")
	tree := func(root string) treeReader {
		return treeReader{
			files: map[string]string{
				root + "/a.dat":     "a",
				root + "/sub/b.dat": "b",
			},
			dirs: map[string][]string{
				root:          {"a.dat", "sub"},
				root + "/sub": {"b.dat"},
			},
		}
	}
	sink := &ObjectSink{
		Store: store, Reader: tree("/w/orig"),
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
	}
	ctx := context.Background()
	for _, p := range []string{"/w/orig/a.dat", "/w/orig/sub/b.dat"} {
		if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
			SourcePath: "hdfs://nn:8020" + p}); err != nil {
			t.Fatal(err)
		}
	}

	sink.Reader = tree("/w/moved")
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/orig",
		DestPath:   "hdfs://nn:8020/w/moved"}); err != nil {
		t.Fatalf("directory rename: %v", err)
	}
	for _, key := range []string{"w/w/moved/a.dat", "w/w/moved/sub/b.dat"} {
		if _, ok := gcsBody(t, store, key); !ok {
			t.Errorf("%s missing after the directory rename", key)
		}
	}
	if stale, err := store.List(ctx, "w/w/orig/"); err != nil {
		t.Fatal(err)
	} else if len(stale) != 0 {
		t.Errorf("objects left under the old prefix: %v", stale)
	}

	if err := sink.Apply(ctx, Operation{TxID: 3, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/moved"}); err != nil {
		t.Fatalf("directory delete: %v", err)
	}
	if remaining, err := store.List(ctx, "w/w/moved"); err != nil {
		t.Fatal(err)
	} else if len(remaining) != 0 {
		t.Errorf("directory delete left %v behind", remaining)
	}
}
