package replication

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
)

// corruptingStore reads back something other than what was stored, which is
// what a store that silently damaged an object looks like from here.
type corruptingStore struct {
	ObjectStore
	reader ObjectReader
}

func (store corruptingStore) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	body, err := store.reader.GetStream(ctx, key)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	payload, err := io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	if len(payload) > 0 {
		payload[0] ^= 0xff // same length, different content
	}
	return io.NopCloser(bytes.NewReader(payload)), nil
}

func isContentMismatch(err error) bool {
	var mismatch *ContentMismatchError
	return errors.As(err, &mismatch)
}

func TestObjectSinkSHA256ReadsBackAndAcceptsAGoodCopy(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a.dat": "hello"},
		SourcePrefix: "hdfs://nn:8020", Verify: VerifySHA256,
	}
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("a good copy must verify: %v", err)
	}
}

func TestObjectSinkSHA256FailsASameLengthCorruption(t *testing.T) {
	for _, worm := range []bool{false, true} {
		fake := newFakeS3(t)
		client := fake.client(t)
		sink := &ObjectSink{
			Store:  corruptingStore{ObjectStore: client, reader: client},
			Reader: mapReader{"/w/a.dat": "hello"}, SourcePrefix: "hdfs://nn:8020",
			WORM: worm, JournalPrefix: "_journal", JournalKey: testJournalKey, Verify: VerifySHA256,
		}
		err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationCopy,
			SourcePath: "hdfs://nn:8020/w/a.dat"})
		if !isContentMismatch(err) {
			t.Fatalf("worm=%v: a same-length corruption must fail the copy, got %v", worm, err)
		}
		if worm && len(sink.journal) != 0 {
			t.Fatalf("a generation that failed verification was journalled: %v", sink.journal)
		}
	}
}

// Without sha256 nothing is read back: the default costs no extra request.
func TestObjectSinkDefaultDoesNotReadBack(t *testing.T) {
	fake := newFakeS3(t)
	client := fake.client(t)
	sink := &ObjectSink{
		Store:  corruptingStore{ObjectStore: client, reader: client},
		Reader: mapReader{"/w/a.dat": "hello"}, SourcePrefix: "hdfs://nn:8020",
	}
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("default mode must not read back: %v", err)
	}
}

// flippingHDFS stores what it is given, with one byte changed: the same
// length, so the length check passes and only content verification can tell.
type flippingHDFS struct {
	*memoryHDFS
}

func (fs *flippingHDFS) Create(name string) (io.WriteCloser, error) {
	return &memoryWriter{close: func(payload []byte) {
		stored := append([]byte(nil), payload...)
		if len(stored) > 0 {
			stored[len(stored)-1] ^= 0x01
		}
		fs.memoryHDFS.files[name] = stored
	}}, nil
}

func TestHDFSSinkLengthModeMissesASameLengthCorruption(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("0123456789")})
	target := &flippingHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{})}
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}
	if err := sink.Apply(context.Background(),
		Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"}); err != nil {
		t.Fatalf("length mode compares lengths only and should accept this: %v", err)
	}
}

func TestHDFSSinkSHA256CatchesASameLengthCorruption(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("0123456789")})
	target := &flippingHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{})}
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr", Verify: VerifySHA256}
	err := sink.Apply(context.Background(),
		Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"})
	if !isContentMismatch(err) {
		t.Fatalf("sha256 mode must fail a same-length corruption, got %v", err)
	}
	if !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("error should name the digest, got %v", err)
	}
	for name := range target.memoryHDFS.files {
		t.Fatalf("a copy that failed verification left %s behind", name)
	}
}

func TestHDFSSinkSHA256AcceptsAGoodCopy(t *testing.T) {
	payload := bytes.Repeat([]byte("abc"), 100000)
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": payload})
	target := newMemoryHDFS(map[string][]byte{})
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr", Verify: VerifySHA256}
	if err := sink.Apply(context.Background(),
		Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"}); err != nil {
		t.Fatal(err)
	}
	if got := target.files["/dr/warehouse/a.parq"]; !bytes.Equal(got, payload) {
		t.Fatal("target does not hold the source bytes")
	}
}
