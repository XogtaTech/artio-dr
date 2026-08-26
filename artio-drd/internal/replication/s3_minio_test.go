package replication

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
)

// Directory operations against MinIO — a real S3 implementation.
//
// The S3 tests elsewhere run against an in-process fake, which is fine for
// behaviour but proves nothing about the wire format of ListObjectsV2. The
// listing is what makes directory delete and directory rename exact, so it is
// worth checking against something that implements the real thing.

const minioAddr = "127.0.0.1:9000"

func minioStore(t *testing.T, bucket string) *cloud.S3Client {
	t.Helper()
	conn, err := net.DialTimeout("tcp", minioAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("minio not reachable at %s", minioAddr)
	}
	conn.Close()

	client, err := cloud.NewS3Client(cloud.S3Config{
		Endpoint: "http://" + minioAddr,
		Region:   "us-east-1",
		Bucket:   bucket,
		// MinIO's default development credentials.
		AccessKeyID:     "minioadmin",
		SecretAccessKey: "minioadmin",
		PathStyle:       true,
		RetryBase:       10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateBucket(context.Background()); err != nil {
		t.Skipf("cannot create bucket %s on minio: %v", bucket, err)
	}
	t.Cleanup(func() {
		// Leave nothing behind: this shares a MinIO with other work.
		keys, err := client.List(context.Background(), "")
		if err != nil {
			return
		}
		for _, key := range keys {
			_ = client.Delete(context.Background(), key)
		}
	})
	return client
}

func TestS3SinkDirectoryOperationsAgainstMinIO(t *testing.T) {
	store := minioStore(t, "artio-dr-dirtest")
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
	moved, err := store.List(ctx, "w/w/moved/")
	if err != nil {
		t.Fatal(err)
	}
	if len(moved) != 2 {
		t.Fatalf("after the rename the new prefix holds %v, want 2 objects", moved)
	}
	stale, err := store.List(ctx, "w/w/orig/")
	if err != nil {
		t.Fatal(err)
	}
	if len(stale) != 0 {
		t.Errorf("objects left under the old prefix: %v", stale)
	}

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

// A listing that spans pages must be followed to the end. MinIO caps a page at
// max-keys, so this writes more objects than one page holds — a client that
// ignores the continuation token silently truncates, which for a directory
// delete means silently leaving data behind.
func TestS3ListFollowsPagination(t *testing.T) {
	store := minioStore(t, "artio-dr-pagetest")
	ctx := context.Background()

	const count = 1200 // over the 1000-key default page size
	for i := 0; i < count; i++ {
		key := "many/" + pad(i) + ".dat"
		if err := store.Put(ctx, key, []byte("x"), ""); err != nil {
			t.Fatal(err)
		}
	}
	keys, err := store.List(ctx, "many/")
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != count {
		t.Fatalf("List returned %d keys, want %d — pagination was not followed", len(keys), count)
	}
}

func pad(n int) string {
	digits := []byte("0000")
	for i := 3; i >= 0 && n > 0; i-- {
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits)
}
