package replication

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

// Every spelling of "outside the place this path names" the pentest of
// 2026-12-21 (E-3/E-4) used, and the ones next to them. A path arrives from
// the primary; none of these may reach a target call at all.
var traversalPaths = []string{
	"/warehouse/../../etc/passwd",
	"/..",
	"/../etc/passwd",
	"/warehouse/./x",
	"/warehouse//x",
	"/warehouse/x/",
	"/warehouse/%2e%2e/%2e%2e/etc/passwd",
	"/warehouse/%2E%2E/x",
	"/warehouse/%2e%2e%2f%2e%2e%2fetc%2fpasswd",
	"/warehouse/a%2fb",
	"/warehouse/%2e",
	"/warehouse/%252e%252e/%252e%252e/etc",
	"/warehouse/%25%32%65/x",
	"/warehouse/..\\..\\etc",
	"/warehouse/a%5c..",
	"/warehouse/a\x00b",
	"hdfs://primary-nn:8020/warehouse/../../etc/passwd",
	"hdfs://primary-nn:8020/../etc",
	"s3a://bucket/warehouse/x",
	"file:///etc/passwd",
	"warehouse/relative",
}

// recordingHDFS remembers every path a target call was given.
type recordingHDFS struct {
	*memoryHDFS
	touched []string
}

func (fs *recordingHDFS) note(names ...string) { fs.touched = append(fs.touched, names...) }

func (fs *recordingHDFS) Create(name string) (io.WriteCloser, error) {
	fs.note(name)
	return fs.memoryHDFS.Create(name)
}
func (fs *recordingHDFS) MkdirAll(name string, mode os.FileMode) error {
	fs.note(name)
	return fs.memoryHDFS.MkdirAll(name, mode)
}
func (fs *recordingHDFS) RemoveAll(name string) error {
	fs.note(name)
	return fs.memoryHDFS.RemoveAll(name)
}
func (fs *recordingHDFS) Rename(oldPath, newPath string) error {
	fs.note(oldPath, newPath)
	return fs.memoryHDFS.Rename(oldPath, newPath)
}
func (fs *recordingHDFS) Chmod(name string, mode os.FileMode) error {
	fs.note(name)
	return fs.memoryHDFS.Chmod(name, mode)
}
func (fs *recordingHDFS) Chown(name, user, group string) error {
	fs.note(name)
	return nil
}
func (fs *recordingHDFS) Chtimes(name string, a, m time.Time) error {
	fs.note(name)
	return nil
}

func traversalSink() (HDFSSink, *recordingHDFS) {
	source := newMemoryHDFS(map[string][]byte{
		"/etc/passwd":     []byte("primary"),
		"/warehouse/a.pq": []byte("a"),
	})
	target := &recordingHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{
		"/etc/passwd":  []byte("dr host file"),
		"/dr/keep.pq":  []byte("keep"),
		"/dr/other.pq": []byte("other"),
	})}
	return HDFSSink{Source: source, Target: target, TargetRoot: "/dr"}, target
}

func TestHDFSSinkRefusesTraversalForEveryOperation(t *testing.T) {
	for _, bad := range traversalPaths {
		operations := []Operation{
			{TxID: 1, Kind: OperationCopy, SourcePath: bad},
			{TxID: 1, Kind: OperationDelete, SourcePath: bad},
			{TxID: 1, Kind: OperationMkdir, DestPath: bad},
			{TxID: 1, Kind: OperationSetAttrs, SourcePath: bad},
			{TxID: 1, Kind: OperationSubtreeSync, SourcePath: bad},
			{TxID: 1, Kind: OperationRename, SourcePath: bad, DestPath: "/warehouse/a.pq"},
			{TxID: 1, Kind: OperationRename, SourcePath: "/warehouse/a.pq", DestPath: bad},
		}
		for _, operation := range operations {
			sink, target := traversalSink()
			err := sink.Apply(context.Background(), operation)
			if err == nil {
				t.Errorf("%s %q: accepted; target calls %q", operation.Kind, bad, target.touched)
				continue
			}
			if len(target.touched) != 0 {
				t.Errorf("%s %q: refused only after touching the target: %q", operation.Kind, bad, target.touched)
			}
			if string(target.files["/etc/passwd"]) != "dr host file" {
				t.Errorf("%s %q: /etc/passwd on the target was changed", operation.Kind, bad)
			}
		}
	}
}

// The configured target root is never itself deleted, overwritten, renamed or
// re-stamped: those operations are allowed only strictly beneath it.
func TestHDFSSinkNeverDestroysTheTargetRoot(t *testing.T) {
	for _, root := range []string{"/", "hdfs://primary-nn:8020", "hdfs://primary-nn:8020/"} {
		for _, operation := range []Operation{
			{TxID: 1, Kind: OperationDelete, SourcePath: root},
			{TxID: 1, Kind: OperationCopy, SourcePath: root},
			{TxID: 1, Kind: OperationSetAttrs, SourcePath: root},
			{TxID: 1, Kind: OperationRename, SourcePath: root, DestPath: "/warehouse/x"},
			{TxID: 1, Kind: OperationRename, SourcePath: "/warehouse/a.pq", DestPath: root},
		} {
			sink, target := traversalSink()
			if err := sink.Apply(context.Background(), operation); err == nil {
				t.Errorf("%s of %q accepted; target calls %q", operation.Kind, root, target.touched)
			}
			if len(target.files) != 3 {
				t.Errorf("%s of %q changed the target: %v", operation.Kind, root, keysOf(target.files))
			}
		}
	}
	// "/" with a target root of "/" is the whole DR namespace.
	sink, target := traversalSink()
	sink.TargetRoot = "/"
	if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationDelete, SourcePath: "/"}); err == nil {
		t.Errorf("DELETE / under target root / accepted; target calls %q", target.touched)
	}
}

// A malformed target root is a configuration error, not something to clean.
func TestHDFSSinkRefusesAnUncleanTargetRoot(t *testing.T) {
	for _, root := range []string{"/dr/../etc", "dr", "/dr//x", "/dr/./x"} {
		sink, target := traversalSink()
		sink.TargetRoot = root
		err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationDelete, SourcePath: "/warehouse/a.pq"})
		if err == nil || len(target.touched) != 0 {
			t.Errorf("target root %q: err=%v calls=%q", root, err, target.touched)
		}
	}
}

// Legitimate names that merely look odd are still replicated where they belong.
func TestHDFSSinkStillReplicatesOrdinaryNames(t *testing.T) {
	for source, want := range map[string]string{
		"/warehouse/a.pq":                        "/dr/warehouse/a.pq",
		"hdfs://primary-nn:8020/warehouse/a.pq":  "/dr/warehouse/a.pq",
		"/warehouse/..hidden":                    "/dr/warehouse/..hidden",
		"/warehouse/x%41":                        "/dr/warehouse/x%41",
		"/warehouse/100%":                        "/dr/warehouse/100%",
		"/warehouse/dt=2026-12-21 10%3A00/a.pq":  "/dr/warehouse/dt=2026-12-21 10%3A00/a.pq",
		"/warehouse/ünïcode/a.pq":                "/dr/warehouse/ünïcode/a.pq",
		"/warehouse/a...b":                       "/dr/warehouse/a...b",
		"/warehouse/zz%zz":                       "/dr/warehouse/zz%zz",
		"/warehouse/space name/file with sp.txt": "/dr/warehouse/space name/file with sp.txt",
	} {
		sink, target := traversalSink()
		sink.Source.(*memoryHDFS).files[strings.TrimPrefix(source, "hdfs://primary-nn:8020")] = []byte("x")
		if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationCopy, SourcePath: source}); err != nil {
			t.Errorf("copy %q: %v", source, err)
			continue
		}
		if string(target.files[want]) != "x" {
			t.Errorf("copy %q did not land at %q: %v", source, want, keysOf(target.files))
		}
	}
}

func TestObjectSinkRefusesTraversalForEveryOperation(t *testing.T) {
	for _, worm := range []bool{false, true} {
		for _, bad := range append(traversalPaths,
			// No segment boundary: the configured prefix is "hdfs://nn:8020".
			"hdfs://nn:8020-evil/w/x",
			"hdfs://nn:80201/w/x",
			// A different scheme or authority than the configured source.
			"hdfs://other-nn:8020/w/x",
			"hdfs://user@nn:8020/w/x",
			"HDFS://nn:8020/w/x",
		) {
			for _, operation := range []Operation{
				{TxID: 1, Kind: OperationCopy, SourcePath: bad},
				{TxID: 1, Kind: OperationDelete, SourcePath: bad},
				{TxID: 1, Kind: OperationRename, SourcePath: bad, DestPath: "/w/a.dat"},
				{TxID: 1, Kind: OperationRename, SourcePath: "/w/a.dat", DestPath: bad},
				{TxID: 1, Kind: OperationMkdir, DestPath: bad},
			} {
				if !worm && operation.Kind == OperationMkdir {
					continue // a no-op in OVERWRITE mode: nothing is keyed
				}
				fake := newFakeS3(t)
				fake.objects["m/w/a.dat"] = []byte("keep")
				fake.objects["other/secret"] = []byte("secret")
				sink := &ObjectSink{
					Store: fake.client(t), Reader: mapReader{"/w/a.dat": "new", "/etc/passwd": "p"},
					SourcePrefix: "hdfs://nn:8020", Prefix: "m", WORM: worm, JournalPrefix: "j",
				}
				err := sink.Apply(context.Background(), operation)
				if err == nil {
					t.Errorf("worm=%v %s %q: accepted; objects %v, journal %q", worm, operation.Kind, bad, fake.keysWithPrefix(""), sink.journal)
					continue
				}
				if len(sink.journal) != 0 {
					t.Errorf("worm=%v %s %q: journaled %q", worm, operation.Kind, bad, sink.journal)
				}
				if got, _ := fake.get("m/w/a.dat"); got != "keep" {
					t.Errorf("worm=%v %s %q: m/w/a.dat = %q", worm, operation.Kind, bad, got)
				}
				if len(fake.keysWithPrefix("")) != 2 {
					t.Errorf("worm=%v %s %q: objects now %v", worm, operation.Kind, bad, fake.keysWithPrefix(""))
				}
			}
		}
	}
}

// DELETE of the source root would empty the whole mirror prefix.
func TestObjectSinkNeverDeletesTheWholePrefix(t *testing.T) {
	for _, root := range []string{"/", "hdfs://nn:8020", "hdfs://nn:8020/"} {
		fake := newFakeS3(t)
		fake.objects["m/w/a.dat"] = []byte("keep")
		fake.objects["m/w/b.dat"] = []byte("keep")
		sink := &ObjectSink{Store: fake.client(t), Reader: mapReader{}, SourcePrefix: "hdfs://nn:8020", Prefix: "m"}
		if err := sink.Apply(context.Background(), Operation{TxID: 1, Kind: OperationDelete, SourcePath: root}); err == nil {
			t.Errorf("DELETE %q accepted", root)
		}
		if len(fake.keysWithPrefix("")) != 2 {
			t.Errorf("DELETE %q removed objects: left %v", root, fake.keysWithPrefix(""))
		}
	}
}

// The source prefix is stripped only at a segment boundary.
func TestObjectSinkStripsTheSourcePrefixOnlyAtASegmentBoundary(t *testing.T) {
	sink := &ObjectSink{SourcePrefix: "hdfs://nn:8020/warehouse", Prefix: "m"}
	if got, err := sink.key("hdfs://nn:8020/warehouse/t/a.dat"); err != nil || got != "m/t/a.dat" {
		t.Errorf("key = %q, %v", got, err)
	}
	if got, err := sink.key("/warehouse/t/a.dat"); err != nil || got != "m/t/a.dat" {
		t.Errorf("cluster-local key = %q, %v", got, err)
	}
	// Same cluster, a sibling of the source prefix: never folded into the
	// mirror as "m/-evil/a.dat", and never given a key that could collide
	// with one inside the prefix.
	for _, outside := range []string{
		"hdfs://nn:8020/warehouse-evil/a.dat", "/warehouse-evil/a.dat", "/other/a.dat",
		"hdfs://nn:8020/warehouse", "/warehouse",
	} {
		if got, err := sink.key(outside); err == nil {
			t.Errorf("key(%q) = %q, want a refusal", outside, got)
		}
	}
}
