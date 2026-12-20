package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
)

// fakeS3 is a minimal in-memory object store: enough of the S3 verbs for the
// sink, so these tests exercise real HTTP and real signing without a bucket.
type fakeS3 struct {
	mu         sync.Mutex
	objects    map[string][]byte
	parts      map[string]map[int][]byte
	multiparts int
	server     *httptest.Server
}

func newFakeS3(t *testing.T) *fakeS3 {
	t.Helper()
	fake := &fakeS3{objects: map[string][]byte{}, parts: map[string]map[int][]byte{}}
	fake.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Path style: /<bucket>/<key>
		key := strings.TrimPrefix(r.URL.Path, "/")
		if idx := strings.Index(key, "/"); idx >= 0 {
			key = key[idx+1:]
		}
		query := r.URL.Query()
		fake.mu.Lock()
		defer fake.mu.Unlock()

		switch {
		// ── multipart ──────────────────────────────────────────────────────
		case r.Method == http.MethodPost && query.Has("uploads"):
			fake.multiparts++
			uploadID := fmt.Sprintf("u%d", fake.multiparts)
			fake.parts[uploadID] = map[int][]byte{}
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprintf(w, `<InitiateMultipartUploadResult><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, uploadID) // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest

		case r.Method == http.MethodPut && query.Get("uploadId") != "":
			uploadID := query.Get("uploadId")
			number, _ := strconv.Atoi(query.Get("partNumber"))
			body, _ := io.ReadAll(r.Body)
			if fake.parts[uploadID] == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			fake.parts[uploadID][number] = body
			w.Header().Set("ETag", fmt.Sprintf(`"part-%d"`, number))
			w.WriteHeader(http.StatusOK)

		case r.Method == http.MethodPost && query.Get("uploadId") != "":
			uploadID := query.Get("uploadId")
			parts := fake.parts[uploadID]
			if parts == nil {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			numbers := make([]int, 0, len(parts))
			for number := range parts {
				numbers = append(numbers, number)
			}
			sort.Ints(numbers)
			var assembled []byte
			for _, number := range numbers {
				assembled = append(assembled, parts[number]...)
			}
			fake.objects[key] = assembled
			delete(fake.parts, uploadID)
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<CompleteMultipartUploadResult><ETag>"done"</ETag></CompleteMultipartUploadResult>`)

		case r.Method == http.MethodDelete && query.Get("uploadId") != "":
			delete(fake.parts, query.Get("uploadId"))
			w.WriteHeader(http.StatusNoContent)

		// ── listing ────────────────────────────────────────────────────────
		// Paginated one key at a time, deliberately: a client that ignores the
		// continuation token passes a single-page fake and then silently
		// truncates every real listing.
		case r.Method == http.MethodGet && query.Get("list-type") == "2":
			prefix := query.Get("prefix")
			var matching []string
			for name := range fake.objects {
				if strings.HasPrefix(name, prefix) {
					matching = append(matching, name)
				}
			}
			sort.Strings(matching)
			if after := query.Get("continuation-token"); after != "" {
				for len(matching) > 0 && matching[0] <= after {
					matching = matching[1:]
				}
			}
			w.Header().Set("Content-Type", "application/xml")
			if len(matching) == 0 {
				fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`)
				return
			}
			head := matching[0]
			truncated := len(matching) > 1
			fmt.Fprintf(w, `<ListBucketResult><IsTruncated>%t</IsTruncated>`+ // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
				`<NextContinuationToken>%s</NextContinuationToken>`+
				`<Contents><Key>%s</Key></Contents></ListBucketResult>`,
				truncated, head, head)

		// ── single-object verbs ────────────────────────────────────────────
		case r.Method == http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			fake.objects[key] = body
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet:
			body, ok := fake.objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter -- test only; a fake server in httptest
		case r.Method == http.MethodHead:
			body, ok := fake.objects[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodDelete:
			delete(fake.objects, key)
			w.WriteHeader(http.StatusNoContent)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(fake.server.Close)
	return fake
}

func (f *fakeS3) multipartUploads() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.multiparts
}

func (f *fakeS3) client(t *testing.T) *cloud.S3Client {
	t.Helper()
	client, err := cloud.NewS3Client(cloud.S3Config{
		Endpoint: f.server.URL, Region: "us-east-1", Bucket: "b",
		AccessKeyID: "ak", SecretAccessKey: "sk", PathStyle: true,
	})
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	return client
}

func (f *fakeS3) get(key string) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	body, ok := f.objects[key]
	return string(body), ok
}

func (f *fakeS3) keysWithPrefix(prefix string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for key := range f.objects {
		if strings.HasPrefix(key, prefix) {
			out = append(out, key)
		}
	}
	// Sorted, so assertions over the result are stable. Go randomises map
	// iteration, so an unsorted helper makes any multi-key comparison flaky.
	sort.Strings(out)
	return out
}

type mapReader map[string]string

func (m mapReader) Open(name string) (io.ReadCloser, error) {
	body, ok := m[name]
	if !ok {
		return nil, fmt.Errorf("no such file %s", name)
	}
	return io.NopCloser(strings.NewReader(body)), nil
}

func TestKeyMapping(t *testing.T) {
	sink := &ObjectSink{SourcePrefix: "hdfs://primary-nn:8020", Prefix: "mirror/primary"}
	cases := map[string]string{
		"hdfs://primary-nn:8020/warehouse/a.dat": "mirror/primary/warehouse/a.dat",
		"/warehouse/a.dat":                       "mirror/primary/warehouse/a.dat",
		// A different authority than configured keeps its path rather than
		// landing at the bucket root.
		"hdfs://other-nn:8020/warehouse/a.dat": "mirror/primary/warehouse/a.dat",
	}
	for input, want := range cases {
		if got := sink.key(input); got != want {
			t.Errorf("key(%q) = %q, want %q", input, got, want)
		}
	}

	bare := &ObjectSink{SourcePrefix: "hdfs://primary-nn:8020"}
	if got := bare.key("hdfs://primary-nn:8020/warehouse/a.dat"); got != "warehouse/a.dat" {
		t.Errorf("no-prefix key = %q", got)
	}
}

func TestOverwriteModeCopiesAndDeletes(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a.dat": "hello"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()

	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("copy: %v", err)
	}
	if body, ok := fake.get("m/w/a.dat"); !ok || body != "hello" {
		t.Fatalf("object = %q present=%v", body, ok)
	}

	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/a.dat"}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := fake.get("m/w/a.dat"); ok {
		t.Fatal("object survived a delete in OVERWRITE mode")
	}
}

// Replication runs behind the primary, so by the time a RENAME is applied the
// rename has already happened upstream: the source path is gone and the data
// is at the destination. Reading the source — the intuitive choice, and what
// this sink did until an end-to-end run caught it — fails every rename of a
// live table.
func TestRenameReadsTheDestinationPath(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t),
		// The primary AFTER the rename: only the destination exists.
		Reader:       mapReader{"/w/c.dat": "body"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()

	// Seed the old key so there is something for the rename to move.
	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("rename: %v", err)
	}
	if body, ok := fake.get("m/w/c.dat"); !ok || body != "body" {
		t.Fatalf("destination object = %q present=%v, want the renamed body", body, ok)
	}
	if _, ok := fake.get("m/w/b.dat"); ok {
		t.Fatal("rename left the source key behind")
	}
}

// A file created in one batch can be deleted before the next is applied. The
// delete is already in the stream behind this copy, so a source the primary
// confirms is gone is a skip rather than a failed batch.
func TestCopySkipsSourceThePrimaryConfirmsGone(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store:        fake.client(t),
		Reader:       treeReader{files: map[string]string{}, dirs: map[string][]string{}},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/gone.dat"}); err != nil {
		t.Fatalf("a vanished source should pass, got: %v", err)
	}
	if keys := fake.keysWithPrefix("m/"); len(keys) != 0 {
		t.Fatalf("a vanished source wrote %v", keys)
	}
}

// The absence has to be confirmed against the primary, not inferred from the
// error — otherwise a permissions failure or a target-side fault is silently
// waved through as "the file was deleted".
func TestCopyFailsWhenAbsenceCannotBeConfirmed(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t),
		// mapReader cannot stat, so nothing can be confirmed.
		Reader:       mapReader{},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/unknown.dat"})
	if err == nil {
		t.Fatal("an unverifiable open failure must fail the batch, not pass as vanished")
	}
}

func TestWORMNeverOverwrites(t *testing.T) {
	fake := newFakeS3(t)
	reader := mapReader{"/w/a.dat": "v1"}
	sink := &ObjectSink{
		Store: fake.client(t), Reader: reader,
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

	// The original must be untouched — that is the entire point of WORM.
	if body, _ := fake.get("w/w/a.dat"); body != "v1" {
		t.Errorf("base object = %q, want the ORIGINAL v1", body)
	}
	if body, _ := fake.get("w/w/a.dat@g11"); body != "v2" {
		t.Errorf("generation object = %q, want v2", body)
	}
}

func TestWORMDeleteLeavesTheObject(t *testing.T) {
	// An immutability policy would refuse the delete, so the sink must not try;
	// the journal carries the intent instead.
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a.dat": "v1"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j",
	}
	ctx := context.Background()
	src := "hdfs://nn:8020/w/a.dat"

	_ = sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy, SourcePath: src})
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationDelete, SourcePath: src}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, ok := fake.get("w/w/a.dat"); !ok {
		t.Fatal("WORM delete removed the object")
	}
}

// The journal is the only record of operations that cannot touch an object, so
// its integrity has to be verifiable on its own terms.
func TestWORMJournalChainDetectsTampering(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a.dat": "v1", "/w/b.dat": "v2"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j",
	}
	ctx := context.Background()
	_ = sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy, SourcePath: "hdfs://nn:8020/w/a.dat"})
	_ = sink.Apply(ctx, Operation{TxID: 2, Kind: OperationCopy, SourcePath: "hdfs://nn:8020/w/b.dat"})
	_ = sink.Apply(ctx, Operation{TxID: 3, Kind: OperationDelete, SourcePath: "hdfs://nn:8020/w/a.dat"})
	if _, err := sink.FlushJournal(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}

	keys := fake.keysWithPrefix("_j/")
	if len(keys) != 1 {
		t.Fatalf("expected one journal object, got %v", keys)
	}
	body, _ := fake.get(keys[0])
	lines := strings.Split(strings.TrimSpace(body), "\n")
	if len(lines) != 3 {
		t.Fatalf("journal has %d lines, want 3", len(lines))
	}

	objectName := strings.TrimPrefix(keys[0], "_j/")
	verify := func(lines []string) error {
		chain := objectName
		for i, line := range lines {
			var entry map[string]json.RawMessage
			if err := json.Unmarshal([]byte(line), &entry); err != nil {
				return fmt.Errorf("line %d: %w", i, err)
			}
			claimed := strings.Trim(string(entry["chain"]), `"`)
			// Recompute over the entry as written, without its chain field.
			cut := strings.LastIndex(line, `,"chain":"`)
			if cut < 0 {
				return fmt.Errorf("line %d has no chain", i)
			}
			original := line[:cut] + "}"
			sum := sha256.Sum256([]byte(chain + original))
			chain = hex.EncodeToString(sum[:])
			if chain != claimed {
				return fmt.Errorf("line %d chain mismatch", i)
			}
		}
		return nil
	}

	if err := verify(lines); err != nil {
		t.Fatalf("intact journal failed verification: %v", err)
	}

	// Removing a line must break every chain value after it.
	if err := verify([]string{lines[0], lines[2]}); err == nil {
		t.Fatal("a removed journal line went undetected")
	}
	// So must editing one.
	edited := append([]string{}, lines...)
	edited[1] = strings.Replace(edited[1], `"txId":2`, `"txId":99`, 1)
	if err := verify(edited); err == nil {
		t.Fatal("an edited journal line went undetected")
	}
}

func TestWORMRequiresJournalPrefix(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a.dat": "v1"},
		SourcePrefix: "hdfs://nn:8020", WORM: true,
	}
	ctx := context.Background()
	_ = sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy, SourcePath: "hdfs://nn:8020/w/a.dat"})
	if _, err := sink.FlushJournal(ctx); err == nil {
		t.Fatal("WORM mode without a journal prefix must fail loudly")
	}
}

func TestSubtreeSyncExpandsIntoPerFileCopies(t *testing.T) {
	// A directory renamed into scope arrives as one SUBTREE_SYNC. Copying just
	// the directory path would replicate nothing and look like success.
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t),
		Reader: treeReader{
			files: map[string]string{
				"/w/t/a.dat":     "one",
				"/w/t/sub/b.dat": "two",
			},
			dirs: map[string][]string{
				"/w/t":     {"a.dat", "sub"},
				"/w/t/sub": {"b.dat"},
			},
		},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	if err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationSubtreeSync, SourcePath: "hdfs://nn:8020/w/t",
	}); err != nil {
		t.Fatalf("subtree sync: %v", err)
	}
	if body, ok := fake.get("m/w/t/a.dat"); !ok || body != "one" {
		t.Errorf("a.dat = %q present=%v", body, ok)
	}
	if body, ok := fake.get("m/w/t/sub/b.dat"); !ok || body != "two" {
		t.Errorf("nested b.dat = %q present=%v", body, ok)
	}
}

func TestSubtreeSyncRefusedWithoutAListableSource(t *testing.T) {
	// Better to fail than to guess at a subtree's contents.
	sink := &ObjectSink{Reader: mapReader{}, SourcePrefix: "hdfs://nn:8020"}
	err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationSubtreeSync, SourcePath: "hdfs://nn:8020/w"})
	if err == nil || !strings.Contains(err.Error(), "list directories") {
		t.Fatalf("expected a refusal, got %v", err)
	}
}

func TestMultipartUploadForLargeObjects(t *testing.T) {
	// Objects past one part must go through the multipart verbs and arrive
	// byte-identical — the path a real HDFS block takes.
	fake := newFakeS3(t)
	body := strings.Repeat("abcdefgh", (cloud.PartSize/8)+1024) // > one part
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/big.dat": body},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	if err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationCopy, SourcePath: "hdfs://nn:8020/w/big.dat"}); err != nil {
		t.Fatalf("large copy: %v", err)
	}
	stored, ok := fake.get("m/w/big.dat")
	if !ok {
		t.Fatal("large object missing")
	}
	if len(stored) != len(body) {
		t.Fatalf("stored %d bytes, sent %d", len(stored), len(body))
	}
	if stored != body {
		t.Fatal("large object round-tripped with different content")
	}
	if fake.multipartUploads() == 0 {
		t.Fatal("object larger than a part did not use multipart")
	}
}

func TestWORMReseedSkipsUnchangedLength(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a.dat": "12345"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "w",
		WORM: true, JournalPrefix: "_j", SkipUnchangedSameLength: true,
	}
	ctx := context.Background()
	src := "hdfs://nn:8020/w/a.dat"

	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: src, FileSize: 5}); err != nil {
		t.Fatalf("first copy: %v", err)
	}
	// A reseed re-dispatches the same unchanged file; it must not gain a
	// generation, and must not journal one either.
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationCopy,
		SourcePath: src, FileSize: 5}); err != nil {
		t.Fatalf("reseed copy: %v", err)
	}
	if _, ok := fake.get("w/w/a.dat@g2"); ok {
		t.Fatal("unchanged file gained a duplicate generation during reseed")
	}
	if _, err := sink.FlushJournal(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
	keys := fake.keysWithPrefix("_j/")
	body, _ := fake.get(keys[0])
	if lines := strings.Count(strings.TrimSpace(body), "\n") + 1; lines != 1 {
		t.Fatalf("journal has %d entries, want only the first copy", lines)
	}
}

func TestRetriesTransientServerErrors(t *testing.T) {
	// 503 SlowDown is what an object store returns under exactly the sustained
	// load a DR mirror produces; one must not fail the batch.
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&attempts, 1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("<Error><Code>SlowDown</Code></Error>"))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	client, err := cloud.NewS3Client(cloud.S3Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "b",
		AccessKeyID: "ak", SecretAccessKey: "sk", PathStyle: true,
		MaxAttempts: 4, RetryBase: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	if err := client.Put(context.Background(), "k", []byte("v"), ""); err != nil {
		t.Fatalf("put should have survived two 503s: %v", err)
	}
	if got := atomic.LoadInt32(&attempts); got != 3 {
		t.Fatalf("made %d attempts, want 3", got)
	}
}

func TestDoesNotRetryClientErrors(t *testing.T) {
	// Retrying a 403 just multiplies a permissions failure.
	var attempts int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer server.Close()

	client, _ := cloud.NewS3Client(cloud.S3Config{
		Endpoint: server.URL, Region: "us-east-1", Bucket: "b",
		AccessKeyID: "ak", SecretAccessKey: "sk", PathStyle: true,
		MaxAttempts: 4, RetryBase: time.Millisecond,
	})
	if err := client.Put(context.Background(), "k", []byte("v"), ""); err == nil {
		t.Fatal("expected the 403 to surface")
	}
	if got := atomic.LoadInt32(&attempts); got != 1 {
		t.Fatalf("made %d attempts on a 403, want 1", got)
	}
}

// treeReader is a listable source for subtree tests.
type treeReader struct {
	files map[string]string
	dirs  map[string][]string
}

func (t treeReader) Open(name string) (io.ReadCloser, error) {
	body, ok := t.files[name]
	if !ok {
		return nil, fmt.Errorf("no such file %s", name)
	}
	return io.NopCloser(strings.NewReader(body)), nil
}

func (t treeReader) Stat(name string) (os.FileInfo, error) {
	if _, ok := t.dirs[name]; ok {
		return fakeInfo{name: pathBase(name), dir: true}, nil
	}
	body, ok := t.files[name]
	if !ok {
		return nil, fmt.Errorf("stat %s: %w", name, os.ErrNotExist)
	}
	return fakeInfo{name: pathBase(name), size: int64(len(body))}, nil
}

func (t treeReader) ReadDir(name string) ([]os.FileInfo, error) {
	names, ok := t.dirs[name]
	if !ok {
		if _, isFile := t.files[name]; !isFile {
			return nil, fmt.Errorf("readdir %s: %w", name, os.ErrNotExist)
		}
		return nil, fmt.Errorf("not a directory %s", name)
	}
	var out []os.FileInfo
	for _, child := range names {
		info, err := t.Stat(name + "/" + child)
		if err != nil {
			return nil, err
		}
		out = append(out, info)
	}
	return out, nil
}

func pathBase(p string) string {
	if idx := strings.LastIndex(p, "/"); idx >= 0 {
		return p[idx+1:]
	}
	return p
}

type fakeInfo struct {
	name string
	size int64
	dir  bool
}

func (f fakeInfo) Name() string       { return f.name }
func (f fakeInfo) Size() int64        { return f.size }
func (f fakeInfo) Mode() os.FileMode  { return 0 }
func (f fakeInfo) ModTime() time.Time { return time.Time{} }
func (f fakeInfo) IsDir() bool        { return f.dir }
func (f fakeInfo) Sys() any           { return nil }

// MKDIR carries its path in DestPath, as it does for the HDFS sink. Reading
// SourcePath journalled every directory against the bare prefix, so the WORM
// history could not say which directory was created.
func TestWORMMkdirJournalsTheDirectory(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
		WORM: true, JournalPrefix: "_j",
	}
	ctx := context.Background()
	if err := sink.Apply(ctx, Operation{TxID: 7, Kind: OperationMkdir,
		DestPath: "hdfs://nn:8020/w/newdir"}); err != nil {
		t.Fatal(err)
	}
	key, err := sink.FlushJournal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := fake.get(key)
	if !strings.Contains(body, `"logical":"m/w/newdir"`) {
		t.Fatalf("MKDIR journal entry does not name the directory: %s", body)
	}
}

// ── directory operations ──────────────────────────────────────────────────
//
// An object store has no directories. HDFS inotify does not say whether a
// renamed or deleted path was a file or a directory, so the sink has to handle
// both — and treating a directory as a file is silent data loss in one
// direction and a halted daemon in the other.

// Deleting a directory must remove everything beneath it. Deleting only the key
// itself removes nothing at all, reports success, and leaves a dropped table
// sitting in the mirror forever while the mirror claims to be in sync.
func TestDeleteOfADirectoryRemovesTheSubtree(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t),
		Reader: mapReader{
			"/w/d/a.dat":     "a",
			"/w/d/sub/b.dat": "b",
			"/w/keep.dat":    "keep",
		},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()
	for _, p := range []string{"/w/d/a.dat", "/w/d/sub/b.dat", "/w/keep.dat"} {
		if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
			SourcePath: "hdfs://nn:8020" + p}); err != nil {
			t.Fatal(err)
		}
	}

	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/d"}); err != nil {
		t.Fatalf("directory delete: %v", err)
	}

	remaining := fake.keysWithPrefix("m/")
	if len(remaining) != 1 || remaining[0] != "m/w/keep.dat" {
		t.Fatalf("after deleting the directory the store holds %v, want only m/w/keep.dat",
			remaining)
	}
}

// A directory whose name is a prefix of a sibling must not take the sibling
// with it: deleting "d" must not touch "d2".
func TestDeleteOfADirectoryDoesNotTakeSiblingPrefixes(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store:        fake.client(t),
		Reader:       mapReader{"/w/d/a.dat": "a", "/w/d2/b.dat": "b"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()
	for _, p := range []string{"/w/d/a.dat", "/w/d2/b.dat"} {
		if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
			SourcePath: "hdfs://nn:8020" + p}); err != nil {
			t.Fatal(err)
		}
	}
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationDelete,
		SourcePath: "hdfs://nn:8020/w/d"}); err != nil {
		t.Fatal(err)
	}
	remaining := fake.keysWithPrefix("m/")
	if len(remaining) != 1 || remaining[0] != "m/w/d2/b.dat" {
		t.Fatalf("store holds %v, want only m/w/d2/b.dat", remaining)
	}
}

// Renaming a directory previously halted replication outright: the sink tried
// to read the directory as a file. Every key beneath it has to move.
func TestRenameOfADirectoryMovesTheSubtree(t *testing.T) {
	fake := newFakeS3(t)
	reader := treeReader{
		files: map[string]string{"/w/orig/a.dat": "a", "/w/orig/sub/b.dat": "b"},
		dirs:  map[string][]string{"/w/orig": {"a.dat", "sub"}, "/w/orig/sub": {"b.dat"}},
	}
	sink := &ObjectSink{
		Store: fake.client(t), Reader: reader,
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()
	for _, p := range []string{"/w/orig/a.dat", "/w/orig/sub/b.dat"} {
		if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
			SourcePath: "hdfs://nn:8020" + p}); err != nil {
			t.Fatal(err)
		}
	}

	// The primary after the rename: the tree is at its new path.
	sink.Reader = treeReader{
		files: map[string]string{"/w/moved/a.dat": "a", "/w/moved/sub/b.dat": "b"},
		dirs:  map[string][]string{"/w/moved": {"a.dat", "sub"}, "/w/moved/sub": {"b.dat"}},
	}
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/orig",
		DestPath:   "hdfs://nn:8020/w/moved"}); err != nil {
		t.Fatalf("directory rename: %v", err)
	}

	got := fake.keysWithPrefix("m/")
	want := []string{"m/w/moved/a.dat", "m/w/moved/sub/b.dat"}
	if len(got) != len(want) {
		t.Fatalf("store holds %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("store holds %v, want %v", got, want)
		}
	}
	if body, _ := fake.get("m/w/moved/sub/b.dat"); body != "b" {
		t.Fatalf("nested file moved with the wrong body: %q", body)
	}
}

// A file rename must not be mistaken for a directory move.
func TestRenameOfAFileStillMovesOneKey(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t),
		Reader: treeReader{
			files: map[string]string{"/w/c.dat": "body"},
			dirs:  map[string][]string{},
		},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()
	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("file rename: %v", err)
	}
	if body, ok := fake.get("m/w/c.dat"); !ok || body != "body" {
		t.Fatalf("renamed object = %q (%v)", body, ok)
	}
}

// When the destination is already gone from the primary, the store decides:
// keys under the old prefix mean the rename moved a directory.
func TestRenameFallsBackToTheStoreWhenTheDestinationIsGone(t *testing.T) {
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t),
		Reader: treeReader{
			files: map[string]string{"/w/orig/a.dat": "a"},
			dirs:  map[string][]string{"/w/orig": {"a.dat"}},
		},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	ctx := context.Background()
	if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://nn:8020/w/orig/a.dat"}); err != nil {
		t.Fatal(err)
	}

	// The destination was removed again before this event was applied, so the
	// primary cannot say what it was.
	sink.Reader = treeReader{files: map[string]string{}, dirs: map[string][]string{}}
	if err := sink.Apply(ctx, Operation{TxID: 2, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/orig",
		DestPath:   "hdfs://nn:8020/w/moved"}); err != nil {
		t.Fatalf("rename of a vanished directory: %v", err)
	}
	if remaining := fake.keysWithPrefix("m/"); len(remaining) != 0 {
		t.Fatalf("stale keys left under the old prefix: %v", remaining)
	}
}

// ── atomic rename ─────────────────────────────────────────────────────────

// stubRenamer stands in for a store that can rename server-side.
type stubRenamer struct {
	ObjectStore
	calls   []string
	renamed bool
	err     error
}

func (s *stubRenamer) Rename(_ context.Context, from, to string) (bool, error) {
	s.calls = append(s.calls, from+" -> "+to)
	return s.renamed, s.err
}

// A store that can rename server-side must not have its data re-read from the
// primary — that is the entire saving.
func TestAtomicRenameSkipsTheGenericPath(t *testing.T) {
	fake := newFakeS3(t)
	reader := &countingReader{inner: mapReader{"/w/c.dat": "body"}}
	store := &stubRenamer{ObjectStore: fake.client(t), renamed: true}
	sink := &ObjectSink{
		Store: store, Reader: reader,
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
		AtomicRename: true,
	}
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 1 || store.calls[0] != "m/w/b.dat -> m/w/c.dat" {
		t.Fatalf("rename calls = %v", store.calls)
	}
	if reader.opens != 0 {
		t.Fatalf("the primary was read %d times during an atomic rename; "+
			"not re-copying the data is the whole point", reader.opens)
	}
}

// A store that declines must fall through to the generic path, not fail.
func TestAtomicRenameDeclinedFallsBackToCopy(t *testing.T) {
	fake := newFakeS3(t)
	store := &stubRenamer{ObjectStore: fake.client(t), renamed: false}
	sink := &ObjectSink{
		Store: store, Reader: mapReader{"/w/c.dat": "body"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
		AtomicRename: true,
	}
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatalf("declined atomic rename should fall back, got: %v", err)
	}
	if body, ok := fake.get("m/w/c.dat"); !ok || body != "body" {
		t.Fatalf("fallback did not copy: %q (%v)", body, ok)
	}
}

// Without the flag the capability is not used at all, so enabling it stays a
// deliberate decision.
func TestAtomicRenameNotUsedUnlessEnabled(t *testing.T) {
	fake := newFakeS3(t)
	store := &stubRenamer{ObjectStore: fake.client(t), renamed: true}
	sink := &ObjectSink{
		Store: store, Reader: mapReader{"/w/c.dat": "body"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
	}
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"}); err != nil {
		t.Fatal(err)
	}
	if len(store.calls) != 0 {
		t.Fatalf("atomic rename was attempted without the flag: %v", store.calls)
	}
}

// A genuine failure must surface rather than being papered over by a fallback
// that might hide a store in an inconsistent state.
func TestAtomicRenameErrorIsNotSwallowed(t *testing.T) {
	fake := newFakeS3(t)
	store := &stubRenamer{ObjectStore: fake.client(t), err: fmt.Errorf("boom")}
	sink := &ObjectSink{
		Store: store, Reader: mapReader{"/w/c.dat": "body"},
		SourcePrefix: "hdfs://nn:8020", Prefix: "m",
		AtomicRename: true,
	}
	err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationRename,
		SourcePath: "hdfs://nn:8020/w/b.dat",
		DestPath:   "hdfs://nn:8020/w/c.dat"})
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("a rename failure must surface, got: %v", err)
	}
}

type countingReader struct {
	inner mapReader
	opens int
}

func (c *countingReader) Open(name string) (io.ReadCloser, error) {
	c.opens++
	return c.inner.Open(name)
}
