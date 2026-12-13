package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"reflect"
	"time"

	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

type HDFSFileSystem interface {
	Open(string) (io.ReadCloser, error)
	Create(string) (io.WriteCloser, error)
	MkdirAll(string, os.FileMode) error
	RemoveAll(string) error
	Rename(string, string) error
	Stat(string) (os.FileInfo, error)
	ReadDir(string) ([]os.FileInfo, error)
	Chmod(string, os.FileMode) error
	Chown(string, string, string) error
	Chtimes(string, time.Time, time.Time) error
}

type HDFSClientAdapter struct {
	Client *hdfs.Client
}

func (adapter HDFSClientAdapter) Open(name string) (io.ReadCloser, error) {
	return adapter.Client.Open(name)
}

func (adapter HDFSClientAdapter) Create(name string) (io.WriteCloser, error) {
	writer, err := adapter.Client.Create(name)
	if err != nil {
		return nil, err
	}
	return &replicatingWriter{FileWriter: writer}, nil
}

func (adapter HDFSClientAdapter) MkdirAll(name string, mode os.FileMode) error {
	return adapter.Client.MkdirAll(name, mode)
}

func (adapter HDFSClientAdapter) RemoveAll(name string) error { return adapter.Client.RemoveAll(name) }
func (adapter HDFSClientAdapter) Rename(oldPath, newPath string) error {
	return adapter.Client.Rename(oldPath, newPath)
}
func (adapter HDFSClientAdapter) Stat(name string) (os.FileInfo, error) {
	return adapter.Client.Stat(name)
}
func (adapter HDFSClientAdapter) ReadDir(name string) ([]os.FileInfo, error) {
	return adapter.Client.ReadDir(name)
}
func (adapter HDFSClientAdapter) Chmod(name string, mode os.FileMode) error {
	return adapter.Client.Chmod(name, mode)
}
func (adapter HDFSClientAdapter) Chown(name, user, group string) error {
	return adapter.Client.Chown(name, user, group)
}
func (adapter HDFSClientAdapter) Chtimes(name string, accessTime, modificationTime time.Time) error {
	return adapter.Client.Chtimes(name, accessTime, modificationTime)
}

type replicatingWriter struct {
	*hdfs.FileWriter
}

func (writer *replicatingWriter) Close() error {
	for attempt := 0; attempt < 20; attempt++ {
		err := writer.FileWriter.Close()
		if err == nil || !hdfs.IsErrReplicating(err) {
			return err
		}
		time.Sleep(100 * time.Millisecond)
	}
	return errors.New("HDFS block replication did not complete")
}

type HDFSSink struct {
	Source     HDFSFileSystem
	Target     HDFSFileSystem
	TargetRoot string

	// Name labels this sink's bytes on the metrics endpoint. Observer is
	// optional; both are unused when it is nil.
	Name     string
	Observer Observer

	// Verify is VerifySHA256 to read every copied file back from the target
	// and compare the SHA-256 of its plaintext with the one computed over the
	// source as it was read; a mismatch fails the copy and removes the
	// temporary file. Anything else compares lengths only. HDFS's own write
	// pipeline already checks each chunk's CRC as it arrives at the
	// DataNodes; this is the end-to-end check, and it costs one full read.
	Verify VerifyMode

	// AllowPlaintextCopy turns off the encryption-zone guard. By default a
	// file read from inside an HDFS encryption zone on the primary is refused
	// unless the file the DR NameNode creates for it is inside one too: a
	// missing DR zone would otherwise land the data as plaintext, silently.
	// The refusal fails that file's operation, not the daemon; the batch
	// retries until the zone exists. Set only for a DR site that is meant to
	// hold plaintext.
	AllowPlaintextCopy bool
}

// PlaintextCopyRefusedError is the per-file failure the encryption-zone guard
// reports: the source is encrypted and its DR copy would not be.
type PlaintextCopyRefusedError struct {
	Source, Target, SourceKey string
}

func (refused *PlaintextCopyRefusedError) Error() string {
	return fmt.Sprintf("refusing to copy %s: it is in an HDFS encryption zone on the primary (key %q) "+
		"but %s on the DR cluster is not in any encryption zone, so the copy would be plaintext. "+
		"Create the DR encryption zone, or set allowPlaintextCopy: true on this sink to accept a "+
		"plaintext copy", refused.Source, refused.SourceKey, refused.Target)
}

// plaintextObserver is the optional Observer extension that counts refusals.
type plaintextObserver interface {
	PlaintextCopyRefused(sink string)
}

// encryptionZoneKey reports whether a file sits in an HDFS encryption zone,
// and the zone's key name.
//
// The HDFS client's FileInfo carries the NameNode's HdfsFileStatusProto in
// Sys(), whose FileEncryptionInfo is set exactly when the file is in a zone.
// That proto type lives in the client's internal package, so it is reached by
// method name rather than by type; anything without the method — a fake, a
// non-HDFS filesystem — reads as unencrypted.
func encryptionZoneKey(info os.FileInfo) (string, bool) {
	if info == nil || info.Sys() == nil {
		return "", false
	}
	method := reflect.ValueOf(info.Sys()).MethodByName("GetFileEncryptionInfo")
	if !method.IsValid() || method.Type().NumIn() != 0 || method.Type().NumOut() != 1 {
		return "", false
	}
	encryption := method.Call(nil)[0]
	if encryption.Kind() == reflect.Pointer && encryption.IsNil() {
		return "", false
	}
	key := ""
	if getKey := encryption.MethodByName("GetKeyName"); getKey.IsValid() &&
		getKey.Type().NumIn() == 0 && getKey.Type().NumOut() == 1 &&
		getKey.Type().Out(0).Kind() == reflect.String {
		key = getKey.Call(nil)[0].String()
	}
	return key, true
}

// sourceEncryption asks the open reader first, which costs nothing, and the
// primary only when the reader cannot say.
func (sink HDFSSink) sourceEncryption(source io.ReadCloser, sourcePath string) (string, bool, error) {
	if stater, ok := source.(interface{ Stat() os.FileInfo }); ok {
		if info := stater.Stat(); info != nil {
			key, encrypted := encryptionZoneKey(info)
			return key, encrypted, nil
		}
	}
	info, err := sink.Source.Stat(sourcePath)
	if err != nil {
		return "", false, fmt.Errorf("stat source %s for its encryption zone: %w", sourcePath, err)
	}
	key, encrypted := encryptionZoneKey(info)
	return key, encrypted, nil
}

func (sink HDFSSink) Apply(ctx context.Context, operation Operation) error {
	if sink.Source == nil || sink.Target == nil {
		return errors.New("source and target HDFS clients are required")
	}
	// Normalised once, here, so every branch below works in cluster-local
	// terms. The daemon reads from exactly one primary, so an authority on an
	// incoming path names that primary and carries no information the client
	// needs — while leaving it in place both misdirects the read and folds the
	// cluster name into the DR namespace.
	operation.SourcePath = hdfsPathOf(operation.SourcePath)
	operation.DestPath = hdfsPathOf(operation.DestPath)
	switch operation.Kind {
	case OperationCopy:
		return sink.copy(ctx, operation)
	case OperationDelete:
		return ignoreNotExist(sink.Target.RemoveAll(sink.targetPath(operation.SourcePath)))
	case OperationMkdir:
		return sink.Target.MkdirAll(sink.targetPath(operation.DestPath), 0o755)
	case OperationRename:
		return sink.rename(ctx, operation)
	case OperationSetAttrs:
		return sink.setAttrs(operation.SourcePath)
	case OperationSubtreeSync:
		return sink.syncSubtree(ctx, operation)
	default:
		return fmt.Errorf("unsupported HDFS operation %s", operation.Kind)
	}
}

func (sink HDFSSink) syncSubtree(ctx context.Context, operation Operation) error {
	info, err := sink.Source.Stat(operation.SourcePath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat subtree source %s: %w", operation.SourcePath, err)
	}
	if !info.IsDir() {
		return sink.copy(ctx, Operation{TxID: operation.TxID, Kind: OperationCopy, SourcePath: operation.SourcePath, FileSize: info.Size()})
	}
	if err := sink.Target.MkdirAll(sink.targetPath(operation.SourcePath), info.Mode().Perm()); err != nil {
		return err
	}
	children, err := sink.Source.ReadDir(operation.SourcePath)
	if err != nil {
		return fmt.Errorf("list subtree source %s: %w", operation.SourcePath, err)
	}
	for _, child := range children {
		childPath := path.Join(operation.SourcePath, child.Name())
		if err := sink.syncSubtree(ctx, Operation{TxID: operation.TxID, Kind: OperationSubtreeSync, SourcePath: childPath}); err != nil {
			return err
		}
	}
	return nil
}

func (sink HDFSSink) setAttrs(sourcePath string) error {
	info, err := sink.Source.Stat(sourcePath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("stat metadata source %s: %w", sourcePath, err)
	}
	targetPath := sink.targetPath(sourcePath)
	// Attribute stamping is best-effort, matching the documented contract and
	// the Java engine: setOwner/setPermission are superuser-only on HDFS, and
	// non-superuser DR principals are a supported deployment. A denied
	// attribute must degrade to a log, never halt replication.
	if err := sink.Target.Chmod(targetPath, info.Mode().Perm()); err != nil {
		logAttrFailure("chmod", targetPath, err)
	}
	if owner, ok := info.(interface {
		Owner() string
		OwnerGroup() string
	}); ok {
		if err := sink.Target.Chown(targetPath, owner.Owner(), owner.OwnerGroup()); err != nil {
			logAttrFailure("chown", targetPath, err)
		}
	}
	accessTime := info.ModTime()
	if accessed, ok := info.(interface{ AccessTime() time.Time }); ok {
		accessTime = accessed.AccessTime()
	}
	if err := sink.Target.Chtimes(targetPath, accessTime, info.ModTime()); err != nil {
		logAttrFailure("chtimes", targetPath, err)
	}
	return nil
}

// logAttrFailure reports a best-effort attribute failure without failing the
// operation. Wired to the standard Go logger; the daemon's structured logging
// can replace this later without touching the sink contract.
func logAttrFailure(operation, targetPath string, err error) {
	log.Printf("artio-dr: SET_ATTRS %s denied for %s: %v (continuing — attribute replication is best-effort)", operation, targetPath, err)
}

func (sink HDFSSink) copy(ctx context.Context, operation Operation) error {
	source, err := sink.Source.Open(operation.SourcePath)
	if err != nil {
		// A source the primary confirms is gone is a skip, not a failure:
		// `hdfs dfs -put` streams through a ._COPYING_ staging name whose
		// CLOSE precedes the rename into place, and a delete landing inside
		// the same window removes files outright. The superseding RENAME or
		// UNLINK later in this stream converges the target either way.
		// Absence is verified against the primary rather than inferred from
		// the error, so a permissions or network failure still fails the
		// batch — matching the Java engine's and ObjectSink's semantics.
		if sink.sourceConfirmedGone(operation.SourcePath) {
			log.Printf("artio-dr: COPY %s skipped — the primary confirms the path no longer exists "+
				"(a later event in this stream supersedes it)", operation.SourcePath)
			return nil
		}
		return fmt.Errorf("open source %s: %w", operation.SourcePath, err)
	}
	defer source.Close()

	targetPath := sink.targetPath(operation.SourcePath)
	temporaryPath := fmt.Sprintf("%s.artio-tx-%d", targetPath, operation.TxID)
	if err := sink.Target.MkdirAll(path.Dir(targetPath), 0o755); err != nil {
		return fmt.Errorf("create target parent: %w", err)
	}
	if err := ignoreNotExist(sink.Target.RemoveAll(temporaryPath)); err != nil {
		return fmt.Errorf("clear temporary target: %w", err)
	}
	sourceKey, sourceEncrypted := "", false
	if !sink.AllowPlaintextCopy {
		if sourceKey, sourceEncrypted, err = sink.sourceEncryption(source, operation.SourcePath); err != nil {
			return err
		}
	}
	target, err := sink.Target.Create(temporaryPath)
	if err != nil {
		return fmt.Errorf("create temporary target %s: %w", temporaryPath, err)
	}
	if sourceEncrypted {
		// Checked on the created file, before a byte is written: the DR
		// NameNode attaches encryption info at create time exactly when the
		// path is inside a zone, so this is the zone the data would land in.
		if err := sink.requireTargetEncrypted(operation.SourcePath, temporaryPath, sourceKey); err != nil {
			_ = target.Close()
			_ = sink.Target.RemoveAll(temporaryPath)
			return err
		}
	}
	var streamed io.Reader = &contextReader{ctx: ctx, reader: source}
	digest := sha256.New()
	if sink.Verify == VerifySHA256 {
		streamed = io.TeeReader(streamed, digest)
	}
	written, copyErr := io.Copy(target, streamed)
	closeErr := target.Close()
	if copyErr != nil {
		_ = sink.Target.RemoveAll(temporaryPath)
		return fmt.Errorf("copy %s: %w", operation.SourcePath, copyErr)
	}
	if closeErr != nil {
		_ = sink.Target.RemoveAll(temporaryPath)
		return fmt.Errorf("close temporary target: %w", closeErr)
	}
	if err := sink.verifyLanded(temporaryPath, written); err != nil {
		_ = sink.Target.RemoveAll(temporaryPath)
		return err
	}
	if sink.Verify == VerifySHA256 {
		if err := sink.verifyContent(ctx, temporaryPath, hex.EncodeToString(digest.Sum(nil)), written); err != nil {
			_ = sink.Target.RemoveAll(temporaryPath)
			return err
		}
	}
	if err := sink.commitCopy(temporaryPath, targetPath, operation.TxID); err != nil {
		return err
	}
	// Counted after the commit, so the total reflects bytes that are actually
	// readable at the target rather than bytes pushed at it.
	observe(sink.Observer).BytesTransferred(sink.Name, written)
	return nil
}

func (sink HDFSSink) requireTargetEncrypted(sourcePath, temporaryPath, sourceKey string) error {
	info, err := sink.Target.Stat(temporaryPath)
	if err != nil {
		return fmt.Errorf("stat %s for its encryption zone: %w", temporaryPath, err)
	}
	if _, encrypted := encryptionZoneKey(info); encrypted {
		return nil
	}
	if counter, ok := sink.Observer.(plaintextObserver); ok {
		counter.PlaintextCopyRefused(sink.Name)
	}
	refused := &PlaintextCopyRefusedError{Source: sourcePath, Target: sink.targetPath(sourcePath), SourceKey: sourceKey}
	log.Printf("artio-dr: ERROR sink %s: %v", sink.Name, refused)
	return refused
}

// verifyLanded confirms the target holds every byte that was read.
//
// Block checksums cannot serve here: when the two sites hold different
// encryption keys the ciphertext differs by design, which is why distcp needs
// -skipcrccheck for a key-disjoint copy. Length survives, because HDFS
// transparent encryption preserves it, so the comparison is still meaningful.
//
// The read count is the reference rather than the source's current size: the
// primary moves while replication runs behind it, and a file appended to since
// the event was raised is not a fault.
func (sink HDFSSink) verifyLanded(temporaryPath string, written int64) error {
	info, err := sink.Target.Stat(temporaryPath)
	if err != nil {
		return fmt.Errorf("stat copied %s: %w", temporaryPath, err)
	}
	if info.Size() != written {
		return fmt.Errorf(
			"copy %s landed short: read %d bytes, target holds %d",
			temporaryPath, written, info.Size())
	}
	return nil
}

// verifyContent reads the temporary target back and compares the SHA-256 of
// its plaintext with the source's. Reads decrypt through the target's own KMS,
// so this holds across zones with different keys, where block checksums
// cannot.
func (sink HDFSSink) verifyContent(ctx context.Context, temporaryPath, sourceHash string, written int64) error {
	landed, err := sink.Target.Open(temporaryPath)
	if err != nil {
		return fmt.Errorf("verify %s: read back: %w", temporaryPath, err)
	}
	defer landed.Close()
	targetHash, targetSize, err := hashStream(ctx, landed)
	if err != nil {
		return fmt.Errorf("verify %s: read back: %w", temporaryPath, err)
	}
	if targetHash != sourceHash || targetSize != written {
		return &ContentMismatchError{Target: temporaryPath, SourceHash: sourceHash, TargetHash: targetHash,
			SourceSize: written, TargetSize: targetSize}
	}
	return nil
}

// sourceConfirmedGone asks the primary whether a path really is absent. Any
// stat error other than NotExist keeps the failure fatal — an unverifiable
// absence must never be waved through as a vanished file.
func (sink HDFSSink) sourceConfirmedGone(sourcePath string) bool {
	_, err := sink.Source.Stat(sourcePath)
	return os.IsNotExist(err)
}

func (sink HDFSSink) commitCopy(temporaryPath, targetPath string, txID int64) error {
	backupPath := fmt.Sprintf("%s.artio-prev-tx-%d", targetPath, txID)
	if err := ignoreNotExist(sink.Target.RemoveAll(backupPath)); err != nil {
		return fmt.Errorf("clear target backup: %w", err)
	}
	hadTarget := false
	if _, err := sink.Target.Stat(targetPath); err == nil {
		hadTarget = true
		if err := sink.Target.Rename(targetPath, backupPath); err != nil {
			return fmt.Errorf("preserve previous target: %w", err)
		}
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("inspect previous target: %w", err)
	}
	if err := sink.Target.Rename(temporaryPath, targetPath); err != nil {
		if hadTarget {
			if rollbackErr := sink.Target.Rename(backupPath, targetPath); rollbackErr != nil {
				return fmt.Errorf("commit target: %v; rollback previous target: %w", err, rollbackErr)
			}
		}
		return fmt.Errorf("commit target %s: %w", targetPath, err)
	}
	if hadTarget {
		if err := ignoreNotExist(sink.Target.RemoveAll(backupPath)); err != nil {
			return fmt.Errorf("remove target backup: %w", err)
		}
	}
	return nil
}

func (sink HDFSSink) rename(ctx context.Context, operation Operation) error {
	sourcePath := sink.targetPath(operation.SourcePath)
	destinationPath := sink.targetPath(operation.DestPath)
	if err := sink.Target.MkdirAll(path.Dir(destinationPath), 0o755); err != nil {
		return err
	}
	if err := sink.Target.Rename(sourcePath, destinationPath); err != nil {
		if _, sourceErr := sink.Target.Stat(sourcePath); !os.IsNotExist(sourceErr) {
			return err
		}
		if _, destinationErr := sink.Target.Stat(destinationPath); destinationErr == nil {
			// Already renamed — a replay of an operation that landed before the
			// watermark advanced.
			return nil
		}
		// Neither path is on the target: the source was never copied here.
		//
		// That is reachable in normal operation. `hdfs dfs -put` writes to a
		// "._COPYING_" name and renames it into place, and that staging name is
		// filtered out — so the file arrives as a SUBTREE_SYNC of the
		// destination. If the file is renamed again on the primary before the
		// daemon replays that sync, the sync finds nothing and correctly skips,
		// and this rename then has no source to move.
		//
		// The data is at the destination on the primary, so copy it from there.
		// syncSubtree already does the right thing for a file, a directory, or
		// a path that has since vanished too.
		return sink.syncSubtree(ctx, Operation{
			TxID:       operation.TxID,
			Kind:       OperationSubtreeSync,
			SourcePath: operation.DestPath,
		})
	}
	return nil
}

func (sink HDFSSink) targetPath(sourcePath string) string {
	// Cluster-local first: path.Join would otherwise fold a qualified source
	// into the target namespace as "/root/hdfs:/nn:8020/warehouse/x".
	return path.Join("/", sink.TargetRoot, hdfsPathOf(sourcePath))
}

func ignoreNotExist(err error) error {
	if os.IsNotExist(err) {
		return nil
	}
	return err
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

func (reader *contextReader) Read(payload []byte) (int, error) {
	select {
	case <-reader.ctx.Done():
		return 0, reader.ctx.Err()
	default:
		return reader.reader.Read(payload)
	}
}
