package replication

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only; random names for emulator buckets and containers, not secrets
	"net"
	"strings"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
)

// These run the real sink over the real Azure Blob protocol, against Azurite.
//
// The unit tests above prove the sink's behaviour over an in-process S3 fake.
// What they cannot prove is that the same behaviour survives a different
// backend — and the reason ObjectStore exists at all is that the WORM layout,
// the generation suffixes and the journal chain have to be identical whichever
// cloud a customer restores from. So the layout assertions here are deliberate
// duplicates of the S3 ones, checking the same keys.

const azuriteAddr = "127.0.0.1:10000"

func azureSinkStore(t *testing.T, container string) *cloud.AzureClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", azuriteAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("azurite not reachable at %s — run: docker run -d -p 10000:10000 "+
			"mcr.microsoft.com/azure-storage/azurite azurite-blob --blobHost 0.0.0.0", azuriteAddr)
	}
	conn.Close()

	client, err := cloud.NewAzureClient(cloud.AzureConfig{
		Account:   "devstoreaccount1",
		Container: container,
		Endpoint:  "http://" + azuriteAddr + "/devstoreaccount1",
		Auth:      cloud.AzureAuthSharedKey,
		// The published emulator key; it authenticates nothing but Azurite.
		AccountKey: "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==",
		RetryBase:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateContainer(context.Background()); err != nil {
		t.Fatalf("create container %s: %v", container, err)
	}
	return client
}

func azureBody(t *testing.T, client *cloud.AzureClient, key string) (string, bool) {
	t.Helper()
	body, err := client.Get(context.Background(), key)
	if err != nil {
		return "", false
	}
	return string(body), true
}

func TestAzureSinkOverwriteMode(t *testing.T) {
	store := azureSinkStore(t, "sink-overwrite")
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
	if body, ok := azureBody(t, store, "w/w/a.dat"); !ok || body != "v1" {
		t.Fatalf("copied blob = %q (%v), want v1", body, ok)
	}

	// Overwrite mode must actually overwrite.
	reader["/w/a.dat"] = "v2"
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("overwrite: %v", err)
	}
	if body, _ := azureBody(t, store, "w/w/a.dat"); body != "v2" {
		t.Fatalf("blob after overwrite = %q, want v2", body)
	}

	// Seed the old key, then rename. The reader is switched to the primary's
	// post-rename state — destination present, source gone — because that is
	// what the daemon actually sees by the time the event is applied.
	if err := sink.Apply(ctx, Operation{TxID: 3, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/b.dat"}); err != nil {
		t.Fatalf("seed for rename: %v", err)
	}
	delete(reader, "/w/b.dat")
	reader["/w/c.dat"] = "b"

	// Rename is copy-then-delete: the new key holds the body, the old is gone.
	if err := sink.Apply(ctx, Operation{TxID: 4, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat", DestPath: "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if body, ok := azureBody(t, store, "w/w/c.dat"); !ok || body != "b" {
		t.Fatalf("renamed blob = %q (%v), want b", body, ok)
	}
	if _, ok := azureBody(t, store, "w/w/b.dat"); ok {
		t.Fatal("rename left the source blob behind")
	}

	if err := sink.Apply(ctx, Operation{TxID: 5, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := azureBody(t, store, "w/w/c.dat"); ok {
		t.Fatal("blob survived a delete")
	}
}

// The same keys the S3 WORM test asserts, produced against Azure. If these ever
// diverge, a restore tool stops being portable across clouds.
func TestAzureSinkWORMLayoutMatchesS3(t *testing.T) {
	store := azureSinkStore(t, "sink-worm")
	reader := mapReader{"/w/a.dat": "v1"}
	sink := &ObjectSink{
		Store: store, Reader: reader,
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j",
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

	if body, _ := azureBody(t, store, "w/w/a.dat"); body != "v1" {
		t.Errorf("base blob = %q, want the ORIGINAL v1", body)
	}
	if body, _ := azureBody(t, store, "w/w/a.dat@g11"); body != "v2" {
		t.Errorf("generation blob = %q, want v2", body)
	}

	// A WORM delete must leave the blob alone — an immutability policy would
	// refuse the request anyway, and the journal is what records the intent.
	if err := sink.Apply(ctx, Operation{TxID: 12, Kind: OperationDelete, SourcePath: src}); err != nil {
		t.Fatalf("worm delete: %v", err)
	}
	if _, ok := azureBody(t, store, "w/w/a.dat"); !ok {
		t.Fatal("WORM delete removed the blob")
	}
}

// The journal has to survive the round trip through a real store and still
// verify, because it is the only record of deletes and renames.
func TestAzureSinkJournalVerifiesAfterRoundTrip(t *testing.T) {
	store := azureSinkStore(t, "sink-journal")
	sink := &ObjectSink{
		Store: store, Reader: mapReader{"/w/a.dat": "v1"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j",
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

	name, raw := readJournal(t, store, journalKey)
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if len(lines) != 3 {
		t.Fatalf("journal has %d lines, want 3", len(lines))
	}
	if err := verifyChain(name, lines); err != nil {
		t.Fatalf("journal written to Azure does not verify: %v", err)
	}

	// And the chain must still catch an edit made in the store.
	tampered := append([]string(nil), lines...)
	tampered[1] = strings.Replace(tampered[1], `"op":"RENAME"`, `"op":"MKDIR"`, 1)
	if err := verifyChain(name, tampered); err == nil {
		t.Fatal("an edited journal line verified; the chain is not protecting anything")
	}
}

// A file larger than one block must stream through the sink and land intact —
// the case that separates a working DR mirror from one that quietly truncates.
func TestAzureSinkStreamsLargeFile(t *testing.T) {
	store := azureSinkStore(t, "sink-large")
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
		t.Fatalf("stored blob differs from source: %d bytes back, %d written", len(got), size)
	}
}

// readJournal fetches a flushed journal and returns its object name — the
// chain seed — alongside the body.
func readJournal(t *testing.T, store *cloud.AzureClient, key string) (string, string) {
	t.Helper()
	if key == "" {
		t.Fatal("FlushJournal reported no key for a journal with entries")
	}
	body, err := store.Get(context.Background(), key)
	if err != nil {
		t.Fatalf("read journal %s: %v", key, err)
	}
	return key[strings.LastIndex(key, "/")+1:], string(body)
}

func verifyChain(objectName string, lines []string) error {
	chain := objectName
	for index, line := range lines {
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			return fmt.Errorf("line %d is not JSON: %w", index, err)
		}
		claimed, _ := entry["chain"].(string)
		delete(entry, "chain")
		// Re-render exactly as the sink did: the chain covers the entry JSON
		// before the chain field was spliced in.
		payload := line[:strings.LastIndex(line, `,"chain":"`)] + "}"
		sum := sha256.Sum256([]byte(chain + payload))
		chain = hex.EncodeToString(sum[:])
		if claimed != chain {
			return fmt.Errorf("line %d chain mismatch", index)
		}
	}
	return nil
}

type bytesReader map[string][]byte

func (b bytesReader) Open(name string) (io.ReadCloser, error) {
	body, ok := b[name]
	if !ok {
		return nil, fmt.Errorf("no such file %s", name)
	}
	return io.NopCloser(bytes.NewReader(body)), nil
}

// Directory operations against a real store. An object store has no
// directories, so these exercise the prefix semantics — and the listing that
// makes them exact — against a real implementation rather than a fake.
func TestAzureSinkDirectoryOperations(t *testing.T) {
	store := azureSinkStore(t, "sink-dirs")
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

	// Rename the directory. Every blob beneath it has to move.
	sink.Reader = tree("/w/moved")
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/orig",
		DestPath:   "hdfs://nn:8020/w/moved"}); err != nil {
		t.Fatalf("directory rename: %v", err)
	}
	for _, key := range []string{"w/w/moved/a.dat", "w/w/moved/sub/b.dat"} {
		if _, ok := azureBody(t, store, key); !ok {
			t.Errorf("%s missing after the directory rename", key)
		}
	}
	stale, err := store.List(ctx, "w/w/orig/")
	if err != nil {
		t.Fatal(err)
	}
	if len(stale) != 0 {
		t.Errorf("blobs left under the old prefix: %v", stale)
	}

	// Delete the directory. The whole subtree has to go.
	if err := sink.Apply(ctx, Operation{TxID: 3, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/moved"}); err != nil {
		t.Fatalf("directory delete: %v", err)
	}
	remaining, err := store.List(ctx, "w/w/moved")
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Errorf("directory delete left %v behind", remaining)
	}
}

// Atomic rename enabled against a store with no DFS endpoint. This is the case
// that actually matters without a real Azure account: the client must decline,
// the sink must fall back, and the result must be indistinguishable from having
// never tried.
func TestAzureSinkAtomicRenameFallsBackCleanly(t *testing.T) {
	store := azureSinkStore(t, "sink-atomic-fallback")
	sink := &ObjectSink{
		Store: store,
		Reader: treeReader{
			files: map[string]string{"/w/c.dat": "body"},
			dirs:  map[string][]string{},
		},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		AtomicRename: true,
	}
	ctx := context.Background()
	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("rename with atomic enabled against a non-DFS endpoint: %v", err)
	}
	if body, ok := azureBody(t, store, "w/w/c.dat"); !ok || body != "body" {
		t.Fatalf("fallback did not produce the object: %q (%v)", body, ok)
	}
}
