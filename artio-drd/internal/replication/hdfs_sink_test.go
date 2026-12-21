package replication

import (
	"bytes"
	"context"
	"io"
	"os"
	"path"
	"sort"
	"strings"
	"testing"
	"time"
)

type memoryHDFS struct {
	files          map[string][]byte
	failRenameFrom string
	modes          map[string]os.FileMode
}

func newMemoryHDFS(files map[string][]byte) *memoryHDFS {
	return &memoryHDFS{files: files, modes: map[string]os.FileMode{}}
}

func (fs *memoryHDFS) Open(name string) (io.ReadCloser, error) {
	payload, exists := fs.files[name]
	if !exists {
		return nil, os.ErrNotExist
	}
	return io.NopCloser(bytes.NewReader(payload)), nil
}

func (fs *memoryHDFS) Create(name string) (io.WriteCloser, error) {
	return &memoryWriter{close: func(payload []byte) { fs.files[name] = payload }}, nil
}

func (fs *memoryHDFS) MkdirAll(string, os.FileMode) error { return nil }
func (fs *memoryHDFS) RemoveAll(name string) error {
	delete(fs.files, name)
	return nil
}
func (fs *memoryHDFS) Rename(oldPath, newPath string) error {
	if oldPath == fs.failRenameFrom {
		return os.ErrPermission
	}
	payload, exists := fs.files[oldPath]
	if !exists {
		return os.ErrNotExist
	}
	delete(fs.files, oldPath)
	fs.files[newPath] = payload
	return nil
}
func (fs *memoryHDFS) Stat(name string) (os.FileInfo, error) {
	payload, exists := fs.files[name]
	if !exists {
		prefix := name + "/"
		for filePath := range fs.files {
			if len(filePath) > len(prefix) && filePath[:len(prefix)] == prefix {
				return memoryFileInfo{name: path.Base(name), directory: true}, nil
			}
		}
		return nil, os.ErrNotExist
	}
	return memoryFileInfo{name: path.Base(name), size: int64(len(payload))}, nil
}
func (fs *memoryHDFS) ReadDir(name string) ([]os.FileInfo, error) {
	var entries []os.FileInfo
	seen := map[string]bool{}
	prefix := name + "/"
	for filePath, payload := range fs.files {
		if len(filePath) <= len(prefix) || filePath[:len(prefix)] != prefix {
			continue
		}
		leaf := filePath[len(prefix):]
		if slash := bytes.IndexByte([]byte(leaf), '/'); slash >= 0 {
			leaf = leaf[:slash]
			if !seen[leaf] {
				entries = append(entries, memoryFileInfo{name: leaf, directory: true})
				seen[leaf] = true
			}
		} else if !seen[leaf] {
			entries = append(entries, memoryFileInfo{name: leaf, size: int64(len(payload))})
			seen[leaf] = true
		}
	}
	return entries, nil
}
func (fs *memoryHDFS) Chmod(name string, mode os.FileMode) error {
	fs.modes[name] = mode
	return nil
}
func (fs *memoryHDFS) Chown(string, string, string) error         { return nil }
func (fs *memoryHDFS) Chtimes(string, time.Time, time.Time) error { return nil }

type memoryWriter struct {
	bytes.Buffer
	close func([]byte)
}

func (writer *memoryWriter) Close() error {
	writer.close(append([]byte(nil), writer.Bytes()...))
	return nil
}

type memoryFileInfo struct {
	name      string
	size      int64
	directory bool
}

func (info memoryFileInfo) Name() string { return info.name }
func (info memoryFileInfo) Size() int64  { return info.size }
func (info memoryFileInfo) Mode() os.FileMode {
	if info.directory {
		return os.ModeDir | 0o755
	}
	return 0o644
}
func (info memoryFileInfo) ModTime() time.Time { return time.Time{} }
func (info memoryFileInfo) IsDir() bool        { return info.directory }
func (info memoryFileInfo) Sys() any           { return nil }

func TestHDFSSinkCopiesThroughTransactionalTemporaryPath(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("new-data")})
	target := newMemoryHDFS(map[string][]byte{"/dr/warehouse/a.parq": []byte("old-data")})
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	err := sink.Apply(context.Background(), Operation{TxID: 42, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"})
	if err != nil {
		t.Fatal(err)
	}
	if got := string(target.files["/dr/warehouse/a.parq"]); got != "new-data" {
		t.Fatalf("target payload = %q, want new-data", got)
	}
	if _, exists := target.files["/dr/warehouse/a.parq.artio-tx-42"]; exists {
		t.Fatal("temporary target remained after commit")
	}
}

func TestHDFSSinkRenameIsIdempotent(t *testing.T) {
	target := newMemoryHDFS(map[string][]byte{"/dr/new": []byte("data")})
	sink := HDFSSink{Source: newMemoryHDFS(map[string][]byte{}), Target: target, TargetRoot: "/dr"}

	err := sink.Apply(context.Background(), Operation{Kind: OperationRename, SourcePath: "/old", DestPath: "/new"})
	if err != nil {
		t.Fatal(err)
	}
}

func TestHDFSSinkRestoresPreviousTargetWhenCommitFails(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("new-data")})
	targetPath := "/dr/warehouse/a.parq"
	temporaryPath := targetPath + ".artio-tx-42"
	target := newMemoryHDFS(map[string][]byte{targetPath: []byte("old-data")})
	target.failRenameFrom = temporaryPath
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	err := sink.Apply(context.Background(), Operation{TxID: 42, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"})
	if err == nil {
		t.Fatal("expected commit failure")
	}
	if got := string(target.files[targetPath]); got != "old-data" {
		t.Fatalf("rollback payload = %q, want old-data", got)
	}
}

func TestHDFSSinkRejectsUnimplementedOperation(t *testing.T) {
	filesystem := newMemoryHDFS(map[string][]byte{})
	sink := HDFSSink{Source: filesystem, Target: filesystem}
	if err := sink.Apply(context.Background(), Operation{Kind: "UNKNOWN"}); err == nil {
		t.Fatal("expected unknown operation to fail closed")
	}
}

func TestHDFSSinkExpandsSubtreeIntoFileCopies(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{
		"/warehouse/table/a.parq":      []byte("a"),
		"/warehouse/table/dt=1/b.parq": []byte("b"),
	})
	target := newMemoryHDFS(map[string][]byte{})
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	if err := sink.Apply(context.Background(), Operation{TxID: 9, Kind: OperationSubtreeSync, SourcePath: "/warehouse/table"}); err != nil {
		t.Fatal(err)
	}
	if string(target.files["/dr/warehouse/table/a.parq"]) != "a" || string(target.files["/dr/warehouse/table/dt=1/b.parq"]) != "b" {
		t.Fatalf("subtree files not copied: %#v", target.files)
	}
}

func TestHDFSSinkStampsCurrentSourceMode(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("a")})
	target := newMemoryHDFS(map[string][]byte{"/dr/warehouse/a.parq": []byte("a")})
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	if err := sink.Apply(context.Background(), Operation{Kind: OperationSetAttrs, SourcePath: "/warehouse/a.parq"}); err != nil {
		t.Fatal(err)
	}
	if target.modes["/dr/warehouse/a.parq"] != 0o644 {
		t.Fatalf("mode = %o, want 644", target.modes["/dr/warehouse/a.parq"])
	}
}

// Regression: SET_ATTRS with a non-superuser DR principal (chown/chmod/chtimes
// denied) must degrade to a log, never halt replication. The documented
// contract says ownership preservation needs a DR-side superuser and
// "degrades to a debug log when denied" — the sink must honor that.
func TestHDFSSinkSetAttrsDegradesOnPermissionDenial(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("a")})
	target := newDenyingAttrHDFS(newMemoryHDFS(map[string][]byte{"/dr/warehouse/a.parq": []byte("a")}))
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	err := sink.Apply(context.Background(), Operation{Kind: OperationSetAttrs, SourcePath: "/warehouse/a.parq"})
	if err != nil {
		t.Fatalf("SET_ATTRS must not fail when attributes are denied: %v", err)
	}
}

// denyingAttrHDFS wraps a filesystem and denies every attribute mutation,
// simulating a non-superuser principal on the DR cluster.
type denyingAttrHDFS struct {
	HDFSFileSystem
}

func newDenyingAttrHDFS(inner HDFSFileSystem) denyingAttrHDFS {
	return denyingAttrHDFS{HDFSFileSystem: inner}
}

func (fs denyingAttrHDFS) Chmod(string, os.FileMode) error            { return os.ErrPermission }
func (fs denyingAttrHDFS) Chown(string, string, string) error         { return os.ErrPermission }
func (fs denyingAttrHDFS) Chtimes(string, time.Time, time.Time) error { return os.ErrPermission }

// A rename whose source was never copied to the target must recover from the
// primary, not halt.
//
// This is reachable in ordinary operation: `hdfs dfs -put` stages to a
// "._COPYING_" name that the filter excludes, so the file arrives as a
// SUBTREE_SYNC of the destination. Rename the file again on the primary before
// that sync is replayed and the sync correctly finds nothing — leaving this
// rename with no source to move. It halted the daemon until it was fixed.
func TestHDFSSinkRenameRecoversWhenTheSourceNeverArrived(t *testing.T) {
	// The primary after the rename: only the destination exists.
	source := newMemoryHDFS(map[string][]byte{
		"/warehouse/renamed.txt": []byte("recovered"),
	})
	target := newMemoryHDFS(map[string][]byte{})

	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}
	err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationRename,
		SourcePath: "/warehouse/original.txt",
		DestPath:   "/warehouse/renamed.txt",
	})
	if err != nil {
		t.Fatalf("rename with no source on the target must recover, got: %v", err)
	}
	body, ok := target.files["/dr/warehouse/renamed.txt"]
	if !ok {
		t.Fatalf("destination was not recovered from the primary; target holds %v",
			keysOf(target.files))
	}
	if string(body) != "recovered" {
		t.Fatalf("recovered body = %q, want \"recovered\"", body)
	}
}

// If the destination is gone from the primary too, there is nothing to recover
// and nothing to fail over — a later event in the stream removed it.
func TestHDFSSinkRenameSkipsWhenBothPathsAreGone(t *testing.T) {
	sink := HDFSSink{
		Source:     newMemoryHDFS(map[string][]byte{}),
		Target:     newMemoryHDFS(map[string][]byte{}),
		TargetRoot: "/dr",
	}
	if err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationRename,
		SourcePath: "/warehouse/a.txt",
		DestPath:   "/warehouse/b.txt",
	}); err != nil {
		t.Fatalf("a rename with nothing left anywhere should pass, got: %v", err)
	}
}

// A genuine rename failure — the source is present on the target but the rename
// itself fails — must still surface rather than being recovered over.
func TestHDFSSinkRenameStillSurfacesRealFailures(t *testing.T) {
	target := newMemoryHDFS(map[string][]byte{"/dr/warehouse/a.txt": []byte("x")})
	target.failRenameFrom = "/dr/warehouse/a.txt"

	sink := HDFSSink{
		Source: newMemoryHDFS(map[string][]byte{"/warehouse/b.txt": []byte("x")}),
		Target: target, TargetRoot: "/dr",
	}
	if err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationRename,
		SourcePath: "/warehouse/a.txt",
		DestPath:   "/warehouse/b.txt",
	}); err == nil {
		t.Fatal("a rename that fails with the source present must surface the error")
	}
}

func keysOf(files map[string][]byte) []string {
	out := make([]string, 0, len(files))
	for name := range files {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// truncatingHDFS drops the tail of every file it stores, standing in for a
// write that reports success but does not land whole.
type truncatingHDFS struct {
	*memoryHDFS
	keep int
}

func (fs *truncatingHDFS) Create(name string) (io.WriteCloser, error) {
	return &memoryWriter{close: func(payload []byte) {
		if len(payload) > fs.keep {
			payload = payload[:fs.keep]
		}
		fs.memoryHDFS.files[name] = payload
	}}, nil
}

// A short landing must fail the operation and leave nothing behind. Checksums
// cannot catch this on a key-disjoint copy — the ciphertext differs by design
// — so length is the check that remains.
func TestCopyFailsWhenTheTargetLandsShort(t *testing.T) {
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": []byte("0123456789")})
	target := &truncatingHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{}), keep: 4}
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	err := sink.Apply(context.Background(),
		Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"})
	if err == nil {
		t.Fatal("a truncated copy was accepted")
	}
	if !strings.Contains(err.Error(), "landed short") {
		t.Fatalf("error should name the short landing, got: %v", err)
	}
	for name := range target.memoryHDFS.files {
		t.Fatalf("a failed copy left %s behind", name)
	}
}

// The happy path must stay unaffected by the check.
func TestCopyAcceptsAFullLanding(t *testing.T) {
	payload := []byte("0123456789")
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": payload})
	target := newMemoryHDFS(map[string][]byte{})
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	if err := sink.Apply(context.Background(),
		Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/warehouse/a.parq"}); err != nil {
		t.Fatal(err)
	}
	if got := target.files["/dr/warehouse/a.parq"]; !bytes.Equal(got, payload) {
		t.Fatalf("target holds %q, want %q", got, payload)
	}
}

// A qualified source must land at the same DR path a cluster-local one does.
// path.Join collapses the "//", so without normalisation the copy goes to
// "/dr/hdfs:/primary-nn:8020/warehouse/..." — the cluster name buried inside
// the DR namespace, which is both wrong and hard to spot.
func TestTargetPathStripsSchemeAndAuthority(t *testing.T) {
	sink := HDFSSink{TargetRoot: "/dr"}
	want := "/dr/warehouse/sales.db/x.parq"
	for _, source := range []string{
		"/warehouse/sales.db/x.parq",
		"hdfs://primary-nn:8020/warehouse/sales.db/x.parq",
		"hdfs://nameservice1/warehouse/sales.db/x.parq",
	} {
		if got, err := sink.targetPath(source); err != nil || got != want {
			t.Errorf("targetPath(%s) = %s, %v, want %s", source, got, err, want)
		}
	}
}

// End to end: a qualified path copies to the cluster-local destination.
func TestCopyAcceptsAFullyQualifiedSourcePath(t *testing.T) {
	payload := []byte("qualified")
	source := newMemoryHDFS(map[string][]byte{"/warehouse/a.parq": payload})
	target := newMemoryHDFS(map[string][]byte{})
	sink := HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}

	err := sink.Apply(context.Background(), Operation{
		TxID: 1, Kind: OperationCopy,
		SourcePath: "hdfs://primary-nn:8020/warehouse/a.parq",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := target.files["/dr/warehouse/a.parq"]; !bytes.Equal(got, payload) {
		t.Fatalf("target holds %q at /dr/warehouse/a.parq; keys=%v", got, keysOf(target.files))
	}
}
