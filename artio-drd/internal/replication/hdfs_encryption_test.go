package replication

import (
	"context"
	"errors"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

// zonedFileInfo has the method *hdfs.FileInfo adds for this, which is all
// encryptionZoneKey looks at.
type zonedFileInfo struct {
	memoryFileInfo
	key       string
	encrypted bool
}

func (info zonedFileInfo) EncryptionInfo() (hdfs.FileEncryptionInfo, bool) {
	if !info.encrypted {
		return hdfs.FileEncryptionInfo{}, false
	}
	return hdfs.FileEncryptionInfo{KeyName: info.key}, true
}

// zonedHDFS is memoryHDFS with encryption zones: a file under a zone's prefix
// reports that zone's key the way the NameNode does, from create onwards.
type zonedHDFS struct {
	*memoryHDFS
	zones   map[string]string // path prefix -> key name
	created []string
}

func (fs *zonedHDFS) zoneKey(name string) (string, bool) {
	for prefix, key := range fs.zones {
		if strings.HasPrefix(name, prefix) {
			return key, true
		}
	}
	return "", false
}

func (fs *zonedHDFS) Create(name string) (io.WriteCloser, error) {
	fs.created = append(fs.created, name)
	fs.files[name] = nil // visible to Stat while under construction, as on HDFS
	return fs.memoryHDFS.Create(name)
}

func (fs *zonedHDFS) Stat(name string) (os.FileInfo, error) {
	info, err := fs.memoryHDFS.Stat(name)
	if err != nil {
		return nil, err
	}
	key, zoned := fs.zoneKey(name)
	return zonedFileInfo{memoryFileInfo: info.(memoryFileInfo), key: key, encrypted: zoned}, nil
}

type refusalCounter struct {
	noopObserver
	refused map[string]int
}

func (counter *refusalCounter) PlaintextCopyRefused(sink string) { counter.refused[sink]++ }

func TestEncryptionZoneKeyAsksTheFileInfo(t *testing.T) {
	if key, ok := encryptionZoneKey(zonedFileInfo{key: "pk", encrypted: true}); !ok || key != "pk" {
		t.Fatalf("encrypted = %q %v", key, ok)
	}
	if _, ok := encryptionZoneKey(zonedFileInfo{}); ok {
		t.Fatal("a file outside any zone read as encrypted")
	}
	if _, ok := encryptionZoneKey(memoryFileInfo{}); ok {
		t.Fatal("a FileInfo without EncryptionInfo read as encrypted")
	}
	if _, ok := encryptionZoneKey(nil); ok {
		t.Fatal("a nil FileInfo read as encrypted")
	}
	// The HDFS client's own type, with no status and as a nil pointer: both
	// unencrypted, neither a panic. The encrypted case is the fork's
	// TestFileInfoEncryptionInfo.
	if _, ok := encryptionZoneKey(&hdfs.FileInfo{}); ok {
		t.Fatal("an empty hdfs.FileInfo read as encrypted")
	}
	if _, ok := encryptionZoneKey((*hdfs.FileInfo)(nil)); ok {
		t.Fatal("a nil *hdfs.FileInfo read as encrypted")
	}
}

// The default: an encrypted source whose DR path is outside any zone is
// refused for that file, before a byte is written, and nothing is left behind.
func TestEncryptedSourceIsRefusedWhenTheDRZoneIsMissing(t *testing.T) {
	source := &zonedHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{
		"/secure/pii.csv": []byte("ssn,1"),
	}), zones: map[string]string{"/secure": "primary-key"}}
	target := &zonedHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{}), zones: map[string]string{}}
	observer := &refusalCounter{refused: map[string]int{}}
	sink := HDFSSink{Source: source, Target: target, Name: "dr", Observer: observer}

	err := sink.Apply(context.Background(), Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/secure/pii.csv"})
	var refused *PlaintextCopyRefusedError
	if !errors.As(err, &refused) {
		t.Fatalf("err = %v, want PlaintextCopyRefusedError", err)
	}
	if !strings.Contains(err.Error(), "/secure/pii.csv") || !strings.Contains(err.Error(), "allowPlaintextCopy") {
		t.Fatalf("error does not name the file and the opt-out: %v", err)
	}
	if len(target.files) != 0 {
		t.Fatalf("target holds %v after a refusal; the plaintext temporary must be removed", target.files)
	}
	if observer.refused["dr"] != 1 {
		t.Fatalf("refusals counted = %v", observer.refused)
	}
}

func TestEncryptedSourceCopiesIntoADRZone(t *testing.T) {
	source := &zonedHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{
		"/secure/pii.csv": []byte("ssn,1"),
	}), zones: map[string]string{"/secure": "primary-key"}}
	target := &zonedHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{}), zones: map[string]string{"/secure": "dr-key"}}
	sink := HDFSSink{Source: source, Target: target}
	if err := sink.Apply(context.Background(), Operation{TxID: 7, Kind: OperationCopy, SourcePath: "/secure/pii.csv"}); err != nil {
		t.Fatal(err)
	}
	if string(target.files["/secure/pii.csv"]) != "ssn,1" {
		t.Fatalf("target = %v", target.files)
	}
}

// Unencrypted sources are untouched by the guard, and the explicit opt-out
// lets an encrypted source land as plaintext.
func TestPlaintextCopyNeedsAnUnencryptedSourceOrTheOptOut(t *testing.T) {
	newSource := func() *zonedHDFS {
		return &zonedHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{
			"/secure/pii.csv": []byte("ssn,1"),
			"/open/a.csv":     []byte("a"),
		}), zones: map[string]string{"/secure": "primary-key"}}
	}
	target := &zonedHDFS{memoryHDFS: newMemoryHDFS(map[string][]byte{}), zones: map[string]string{}}
	if err := (HDFSSink{Source: newSource(), Target: target}).Apply(context.Background(),
		Operation{TxID: 1, Kind: OperationCopy, SourcePath: "/open/a.csv"}); err != nil {
		t.Fatalf("unencrypted source: %v", err)
	}
	if err := (HDFSSink{Source: newSource(), Target: target, AllowPlaintextCopy: true}).Apply(context.Background(),
		Operation{TxID: 2, Kind: OperationCopy, SourcePath: "/secure/pii.csv"}); err != nil {
		t.Fatalf("opted out: %v", err)
	}
	if string(target.files["/secure/pii.csv"]) != "ssn,1" {
		t.Fatalf("target = %v", target.files)
	}
}
