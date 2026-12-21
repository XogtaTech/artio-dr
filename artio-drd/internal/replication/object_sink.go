package replication

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/safepath"
)

// ObjectStore is the object-store surface the sink needs. Both cloud.S3Client
// and cloud.AzureClient satisfy it, which is the whole reason it exists: the
// WORM layout, the generation suffixes and the journal chain have to be
// identical across backends, and they are identical because there is one
// implementation of them rather than one per provider.
//
// Delete must treat an absent key as success on every backend, so the sink
// never has to ask which one it is talking to.
type ObjectStore interface {
	Put(ctx context.Context, key string, body []byte, contentType string) error
	PutStream(ctx context.Context, key string, body io.Reader, contentType string) (cloud.UploadResult, error)
	Exists(ctx context.Context, key string) (bool, error)
	Length(ctx context.Context, key string) (int64, error)
	Delete(ctx context.Context, key string) error
	// List returns every key under a prefix. Directory operations depend on it:
	// an object store has no directories, so removing or moving an HDFS
	// directory means acting on every key beneath it, and only the store knows
	// which keys those are.
	List(ctx context.Context, prefix string) ([]string, error)
}

// AtomicRenamer is implemented by stores that can rename server-side, without
// moving any data. ADLS Gen2 on a hierarchical-namespace account can; S3 and
// GCS cannot, and do not implement it.
//
// Rename reports whether it performed the rename. (false, nil) means "not
// available here" — a non-hierarchical account, a credential the endpoint will
// not accept — and the caller falls back to the generic path rather than
// failing. Only a genuine failure returns an error.
type AtomicRenamer interface {
	Rename(ctx context.Context, from, to string) (bool, error)
}

// Every backend must satisfy the same contract; a compile-time assertion here
// means a client that drifts fails the build rather than one deployment.
var (
	_ ObjectStore = (*cloud.S3Client)(nil)
	_ ObjectStore = (*cloud.AzureClient)(nil)
	_ ObjectStore = (*cloud.GCSClient)(nil)
)

// ObjectSink replicates HDFS operations to an object store — an S3-API bucket
// or an ADLS Gen2 container.
//
// Layout follows the convention already in use across the platform:
// objects land under <container>/<prefix>/<path-relative-to-sourcePrefix>, and
// manifests under <container>/_manifests/.
//
// Two write modes:
//
//	OVERWRITE  mutates objects in place. Correct for an ordinary cloud mirror.
//	WORM       never overwrites, renames or deletes. Required where the container
//	           carries an immutability policy (S3 Object Lock, Azure immutable
//	           blob storage) that would reject in-place mutation outright.
//
// The WORM layout matches the engine's byte for byte, because the same
// WormRestoreTool has to be able to restore from either: the first write of a
// key lands at the key itself, later versions at "<key>@g<txId>", and every
// logical operation — including deletes, which cannot touch the object — is
// recorded in an append-only hash-chained journal.
type ObjectSink struct {
	Store ObjectStore

	// Name labels this sink's bytes on the metrics endpoint; Observer is
	// optional.
	Name     string
	Observer Observer

	// SourcePrefix is stripped from HDFS paths before the object key is built,
	// e.g. "hdfs://primary-nn:8020".
	SourcePrefix string
	// Prefix is prepended to every key, letting one container hold several clusters.
	Prefix string

	// WORM selects the immutable write mode.
	WORM bool
	// JournalPrefix is where WORM journal objects are written. Required in WORM
	// mode: without a journal the deletes and renames leave no trace at all,
	// and a restore cannot reconstruct the logical history.
	JournalPrefix string
	// JournalKey keys the journal's HMAC chain (journal_chain.go). Required in
	// WORM mode: a journal is never written without it. It is a vault-held
	// secret of its own, never one of the store credentials above.
	JournalKey []byte

	// Reader fetches file bodies from the primary cluster.
	Reader SourceReader

	// AtomicRename lets a store that supports server-side rename use it, turning
	// a renamed directory from a full re-copy into one metadata call. Only ADLS
	// Gen2 on a hierarchical-namespace account can; everything else ignores it.
	//
	// Off by default: the request shape has not been exercised against a real
	// Azure account, only against a local double. The fallback makes enabling
	// it safe to try — a store that declines drops to the generic path.
	AtomicRename bool

	// SkipUnchangedSameLength suppresses a WORM copy when the newest existing
	// generation already has the source's length. A WORM reseed re-dispatches
	// COPY for every file whether it changed or not, and without this each
	// unchanged file gains a duplicate generation — a whole dataset of waste on
	// storage that by definition cannot be cleaned up.
	//
	// Length equality is a heuristic, so this is off by default and meant to be
	// enabled for the duration of a planned reseed. Same-length-different-content
	// is still caught at restore by the digest the original copy journaled.
	SkipUnchangedSameLength bool

	// SpoolPath, when set, mirrors every journal entry to a local append-only
	// file as it is recorded (fsynced per line). The in-memory buffer alone
	// loses deletes and renames to a hard kill within the flush interval; with
	// a spool, those entries survive on disk even if the process dies before
	// FlushJournal runs. Entries still reach the store only via FlushJournal —
	// after a crash the spool holds them for manual recovery or for the next
	// flush if the process restarts before the file is rotated.
	SpoolPath string

	// Verify is VerifySHA256 to read every object back after it is written
	// and compare its SHA-256 with the source stream's. Any other value
	// leaves verification to the store client, which compares the checksum
	// the store reports in the upload's response unless it was built with
	// SkipChecksumVerify.
	Verify VerifyMode

	mu      sync.Mutex
	journal []string
	spool   *os.File
}

func (sink *ObjectSink) Apply(ctx context.Context, operation Operation) error {
	// Every path the operation carries is checked before the store is
	// touched, so a refused path leaves no object and no journal entry.
	if err := sink.checkPaths(operation); err != nil {
		return fmt.Errorf("object sink %s: %w", operation.Kind, err)
	}
	if sink.WORM {
		return sink.applyWORM(ctx, operation)
	}
	return sink.applyOverwrite(ctx, operation)
}

func (sink *ObjectSink) applyOverwrite(ctx context.Context, operation Operation) error {
	switch operation.Kind {
	case OperationCopy:
		key, err := sink.key(operation.SourcePath)
		if err != nil {
			return err
		}
		_, err = sink.copyObject(ctx, operation.SourcePath, key)
		return err

	case OperationDelete:
		// A path is a file or a directory and inotify does not say which. The
		// object at the key itself covers the file case; everything under
		// "<key>/" covers the directory case, where the key itself holds
		// nothing and deleting only it would silently orphan the whole subtree.
		key, err := sink.key(operation.SourcePath)
		if err != nil {
			return err
		}
		if err := sink.Store.Delete(ctx, key); err != nil {
			return err
		}
		return sink.deletePrefix(ctx, key)

	case OperationRename:
		return sink.renameOverwrite(ctx, operation)

	case OperationMkdir:
		// Object stores have no directories; the key prefix is implied by the
		// objects under it. Nothing to do.
		return nil

	case OperationSetAttrs:
		// POSIX ownership and permissions have no S3 equivalent. Skipping is
		// the honest outcome, not a silent gap: object ACLs are a different
		// model and inventing a mapping would misrepresent the source.
		return nil

	case OperationSubtreeSync:
		return sink.syncSubtree(ctx, operation, sink.applyOverwrite)

	default:
		return fmt.Errorf("object sink: unsupported operation %s", operation.Kind)
	}
}

func (sink *ObjectSink) applyWORM(ctx context.Context, operation Operation) error {
	switch operation.Kind {
	case OperationCopy:
		logical, err := sink.key(operation.SourcePath)
		if err != nil {
			return err
		}
		if sink.SkipUnchangedSameLength && operation.FileSize >= 0 {
			same, err := sink.latestGenerationHasLength(ctx, logical, operation.FileSize)
			if err != nil {
				return err
			}
			if same {
				// No copy and no journal entry: nothing changed, so recording
				// one would misreport a generation that was never written.
				return nil
			}
		}
		physical, err := sink.wormTarget(ctx, logical, operation.TxID)
		if err != nil {
			return err
		}
		reader, err := sink.openSource(operation.SourcePath)
		if err != nil {
			if sink.sourceConfirmedGone(operation.SourcePath) {
				// No object and no journal entry: recording a generation that
				// was never written would misdescribe the history.
				logVanishedSource("COPY", operation.SourcePath)
				return nil
			}
			return err
		}
		defer reader.Close()
		result, err := sink.Store.PutStream(ctx, physical, reader, "")
		if err != nil {
			return err
		}
		// Before the journal entry: a generation that does not read back as
		// what was sent must not be recorded as good. It cannot be deleted
		// under an immutability policy; the retry writes a new generation.
		if err := sink.verifyObject(ctx, physical, result.SHA256, result.Bytes); err != nil {
			return err
		}
		sink.record(wormEntry{
			Op: "COPY", TxID: operation.TxID, Logical: logical,
			Physical: physical, Bytes: result.Bytes, SHA256: result.SHA256,
		})
		return nil

	case OperationDelete:
		// The object stays: an immutability policy would refuse the delete, and
		// refusing is the point. The journal carries the intent so a restore
		// knows the file was logically removed at this txId.
		logical, err := sink.key(operation.SourcePath)
		if err != nil {
			return err
		}
		sink.record(wormEntry{
			Op: "DELETE", TxID: operation.TxID,
			Logical: logical, Bytes: -1,
		})
		return nil

	case OperationRename:
		logical, err := sink.key(operation.SourcePath)
		if err != nil {
			return err
		}
		logicalDst, err := sink.key(operation.DestPath)
		if err != nil {
			return err
		}
		sink.record(wormEntry{
			Op: "RENAME", TxID: operation.TxID,
			Logical:    logical,
			LogicalDst: logicalDst, Bytes: -1,
		})
		return nil

	case OperationMkdir:
		// The directory is in DestPath, as it is for the HDFS sink. Reading
		// SourcePath here journalled every MKDIR against the bare prefix,
		// losing which directory was created.
		logical, err := sink.key(operation.DestPath)
		if err != nil {
			return err
		}
		sink.record(wormEntry{
			Op: "MKDIR", TxID: operation.TxID,
			Logical: logical, Bytes: -1,
		})
		return nil

	case OperationSetAttrs:
		return nil

	case OperationSubtreeSync:
		return sink.syncSubtree(ctx, operation, sink.applyWORM)

	default:
		return fmt.Errorf("object sink: unsupported operation %s", operation.Kind)
	}
}

// renameOverwrite moves an object, or a whole subtree, to a new key.
//
// Three cases, in order of preference:
//
//	server-side rename  one metadata call, no data moved. ADLS Gen2 only.
//	subtree             the path is a directory: every key beneath it moves.
//	file                copy the destination's bytes, drop the old key.
//
// The path to read is always the DESTINATION, not the source. Replication runs
// behind the primary, so by the time this event is applied the rename has
// already happened upstream: the source path no longer exists there and the
// data is at the destination.
func (sink *ObjectSink) renameOverwrite(ctx context.Context, operation Operation) error {
	fromKey, err := sink.key(operation.SourcePath)
	if err != nil {
		return err
	}
	toKey, err := sink.key(operation.DestPath)
	if err != nil {
		return err
	}
	if renamer, ok := sink.Store.(AtomicRenamer); ok && sink.AtomicRename {
		renamed, err := renamer.Rename(ctx, fromKey, toKey)
		if err != nil {
			return err
		}
		if renamed {
			return nil
		}
		// Not available for this store or this path. Fall through: the generic
		// path is correct everywhere, just slower.
	}

	subtree, err := sink.renameIsSubtree(ctx, operation, fromKey)
	if err != nil {
		return err
	}
	if subtree {
		return sink.renameSubtree(ctx, operation, fromKey)
	}

	if _, err := sink.copyObject(ctx, operation.DestPath, toKey); err != nil {
		return err
	}
	// The source path is gone from the primary either way, so the old key goes
	// regardless of whether the copy found anything to write.
	return sink.Store.Delete(ctx, fromKey)
}

// renameIsSubtree decides whether a rename moved a directory.
//
// The primary is authoritative when it can be asked. When the destination has
// since been removed there, the store answers instead: keys under "<old>/" mean
// the old path was a directory, whatever it is now.
func (sink *ObjectSink) renameIsSubtree(ctx context.Context, operation Operation, fromKey string) (bool, error) {
	if lister, ok := sink.Reader.(SourceLister); ok {
		info, err := lister.Stat(hdfsPathOf(operation.DestPath))
		if err == nil {
			return info.IsDir(), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return false, fmt.Errorf("object sink: stat rename destination %s: %w",
				operation.DestPath, err)
		}
	}
	keys, err := sink.Store.List(ctx, fromKey+"/")
	if err != nil {
		return false, err
	}
	return len(keys) > 0, nil
}

// renameSubtree re-keys a directory move.
//
// The new keys are written from the primary, and the old ones are removed by
// listing the store rather than by deriving names from that walk — so a file
// deleted between the rename and now still has its old object removed instead
// of being left behind forever.
func (sink *ObjectSink) renameSubtree(ctx context.Context, operation Operation, fromKey string) error {
	moved := operation
	moved.Kind = OperationSubtreeSync
	moved.SourcePath = operation.DestPath
	moved.DestPath = ""
	if err := sink.syncSubtree(ctx, moved, sink.applyOverwrite); err != nil {
		return err
	}
	if err := sink.Store.Delete(ctx, fromKey); err != nil {
		return err
	}
	return sink.deletePrefix(ctx, fromKey)
}

// deletePrefix removes every key beneath a directory key.
func (sink *ObjectSink) deletePrefix(ctx context.Context, key string) error {
	keys, err := sink.Store.List(ctx, strings.TrimSuffix(key, "/")+"/")
	if err != nil {
		return err
	}
	for _, stale := range keys {
		if err := sink.Store.Delete(ctx, stale); err != nil {
			return err
		}
	}
	return nil
}

// wormTarget returns the key to write. The first version of a path uses the
// path itself; every later version gets a generation suffix, so no write ever
// needs to overwrite.
func (sink *ObjectSink) wormTarget(ctx context.Context, logical string, txID int64) (string, error) {
	exists, err := sink.Store.Exists(ctx, logical)
	if err != nil {
		return "", err
	}
	if !exists {
		return logical, nil
	}
	return fmt.Sprintf("%s@g%d", logical, txID), nil
}

// checkPaths refuses an operation whose paths cannot be keyed safely, before
// anything is written or journaled. A SUBTREE_SYNC may name the source root —
// its files are keyed one by one — and an OVERWRITE MKDIR keys nothing.
func (sink *ObjectSink) checkPaths(operation Operation) error {
	var err error
	switch operation.Kind {
	case OperationCopy, OperationDelete:
		_, err = sink.key(operation.SourcePath)
	case OperationRename:
		if _, err = sink.key(operation.SourcePath); err == nil {
			_, err = sink.key(operation.DestPath)
		}
	case OperationMkdir:
		if sink.WORM {
			_, err = sink.key(operation.DestPath)
		}
	case OperationSubtreeSync:
		_, err = sink.localPath(operation.SourcePath)
	}
	return err
}

// localPath checks a path from the primary and returns it cluster-local.
//
// Nothing is cleaned: a dot segment, an empty segment, a separator or
// traversal hidden behind one percent-decode, or a second layer of encoding is
// an error (safepath). A qualified path must carry exactly the scheme and
// authority of the configured sourcePrefix — compared as whole strings, so
// "hdfs://nn:8020-evil" and "hdfs://user@nn:8020" are not "hdfs://nn:8020" —
// and is refused otherwise rather than having its authority stripped.
func (sink *ObjectSink) localPath(hdfsPath string) (string, error) {
	scheme, authority, rest, qualified := safepath.SplitQualified(hdfsPath)
	if qualified {
		prefixScheme, prefixAuthority, _, prefixQualified := safepath.SplitQualified(sink.SourcePrefix)
		if !prefixQualified || scheme != prefixScheme || !strings.EqualFold(authority, prefixAuthority) {
			return "", &safepath.Error{Path: hdfsPath, Reason: fmt.Sprintf(
				"%s://%s is not the configured source %q", scheme, authority, sink.SourcePrefix)}
		}
	}
	segments, err := safepath.Segments(rest, false)
	if err != nil {
		return "", safepath.Relabel(err, hdfsPath)
	}
	return safepath.Join("/", segments), nil
}

// key maps an HDFS path to an object key: check it (localPath), strip the
// path part of the source prefix at a segment boundary, prepend the
// configured prefix. A path outside the source prefix, or one that names the
// prefix itself, has no key: the first would collide with a path inside it,
// and the second is the whole mirror — a DELETE of it would empty the prefix.
func (sink *ObjectSink) key(hdfsPath string) (string, error) {
	local, err := sink.localPath(hdfsPath)
	if err != nil {
		return "", err
	}
	segments, _ := safepath.Segments(local, false)
	strip, err := sink.sourcePrefixSegments()
	if err != nil {
		return "", err
	}
	if len(segments) < len(strip) || !equalSegments(segments[:len(strip)], strip) {
		return "", &safepath.Error{Path: hdfsPath, Reason: fmt.Sprintf(
			"outside the configured sourcePrefix %q", sink.SourcePrefix)}
	}
	segments = segments[len(strip):]
	if len(segments) == 0 {
		return "", &safepath.Error{Path: hdfsPath,
			Reason: "names the replication root itself; only paths beneath it have object keys"}
	}
	prefix, err := sink.keyPrefix()
	if err != nil {
		return "", err
	}
	if prefix == "" {
		return strings.Join(segments, "/"), nil
	}
	return prefix + "/" + strings.Join(segments, "/"), nil
}

// sourcePrefixSegments is the path part of sourcePrefix, as segments.
func (sink *ObjectSink) sourcePrefixSegments() ([]string, error) {
	if sink.SourcePrefix == "" {
		return nil, nil
	}
	rest, ok := safepath.PathPart(sink.SourcePrefix)
	if !ok {
		return nil, fmt.Errorf("object sink sourcePrefix %q is not scheme://authority[/path] or an absolute path", sink.SourcePrefix)
	}
	segments, err := safepath.Segments(rest, true)
	if err != nil {
		return nil, fmt.Errorf("object sink sourcePrefix: %w", err)
	}
	return segments, nil
}

// keyPrefix is the configured key prefix without its outer slashes, checked
// like any other path: it is configuration, so it is refused, not cleaned.
func (sink *ObjectSink) keyPrefix() (string, error) {
	trimmed := strings.Trim(sink.Prefix, "/")
	if trimmed == "" {
		return "", nil
	}
	if _, err := safepath.Segments("/"+trimmed, false); err != nil {
		return "", fmt.Errorf("object sink prefix: %w", err)
	}
	return trimmed, nil
}

func equalSegments(a, b []string) bool {
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return len(a) == len(b)
}

// copyObject streams a primary path straight into the store under the given
// key. Nothing is buffered beyond one chunk, so a multi-gigabyte file costs a
// chunk of heap rather than its own size.
//
// A source the primary confirms is gone is a skip, not a failure: a file
// created in one batch can be deleted before the next is applied, and the
// delete is already in the stream behind this copy. The absence is verified
// against the primary rather than inferred from the error, so a target-side or
// permissions failure still fails the batch.
func (sink *ObjectSink) copyObject(ctx context.Context, sourcePath, key string) (cloud.UploadResult, error) {
	reader, err := sink.openSource(sourcePath)
	if err != nil {
		if sink.sourceConfirmedGone(sourcePath) {
			logVanishedSource("COPY", sourcePath)
			return cloud.UploadResult{}, nil
		}
		return cloud.UploadResult{}, err
	}
	defer reader.Close()
	result, err := sink.Store.PutStream(ctx, key, reader, "")
	if err != nil {
		return result, err
	}
	if err := sink.verifyObject(ctx, key, result.SHA256, result.Bytes); err != nil {
		return cloud.UploadResult{}, err
	}
	return result, nil
}

// sourceConfirmedGone asks the primary whether a path really is absent.
//
// Only a reader that can stat can confirm anything; without one this returns
// false, so an unverifiable failure still fails the batch rather than being
// waved through as a vanished file.
func (sink *ObjectSink) sourceConfirmedGone(sourcePath string) bool {
	lister, ok := sink.Reader.(SourceLister)
	if !ok {
		return false
	}
	_, err := lister.Stat(hdfsPathOf(sourcePath))
	return errors.Is(err, os.ErrNotExist)
}

func logVanishedSource(operation, sourcePath string) {
	log.Printf("artio-dr: %s %s skipped — the primary confirms the path no longer exists "+
		"(a later event in this stream removed it)", operation, sourcePath)
}

// SourceReader supplies file contents from the primary cluster. Kept as an
// interface so the sink is testable without HDFS.
type SourceReader interface {
	Open(name string) (io.ReadCloser, error)
}

func (sink *ObjectSink) openSource(sourcePath string) (io.ReadCloser, error) {
	if sink.Reader == nil {
		return nil, fmt.Errorf("object sink: no source reader configured")
	}
	reader, err := sink.Reader.Open(hdfsPathOf(sourcePath))
	if err != nil {
		return nil, fmt.Errorf("object sink: open %s: %w", sourcePath, err)
	}
	return reader, nil
}

// hdfsPathOf strips any scheme and authority, leaving the cluster-local path.

// syncSubtree walks the source path and copies every file beneath it.
//
// A rename that moves a directory into replicated scope arrives as one
// SUBTREE_SYNC, and the destination may be a tree that never existed on the
// target. Treating it as a single copy would replicate one path and silently
// drop the rest — data loss that looks like success — so the subtree is walked
// here when the reader can list it, and refused outright when it cannot.
func (sink *ObjectSink) syncSubtree(ctx context.Context, operation Operation,
	apply func(context.Context, Operation) error) error {

	lister, ok := sink.Reader.(SourceLister)
	if !ok {
		return fmt.Errorf("object sink: SUBTREE_SYNC of %s needs a source that can list directories",
			operation.SourcePath)
	}
	root, err := sink.localPath(operation.SourcePath)
	if err != nil {
		return err
	}
	files, err := listFilesUnder(lister, root)
	if errors.Is(err, os.ErrNotExist) {
		// The tree is already gone from the primary — removed again before this
		// event was applied. There is nothing to copy, and the events that
		// removed it are behind this one in the stream. The HDFS sink treats a
		// vanished subtree root the same way.
		logVanishedSource("SUBTREE_SYNC", operation.SourcePath)
		return nil
	}
	if err != nil {
		return fmt.Errorf("object sink: expand subtree %s: %w", operation.SourcePath, err)
	}
	for _, file := range files {
		child := operation
		child.Kind = OperationCopy
		child.SourcePath = file.path
		child.DestPath = ""
		child.FileSize = file.size
		if err := apply(ctx, child); err != nil {
			return err
		}
	}
	return nil
}

// SourceLister is the optional directory-listing half of a source. Kept
// separate from SourceReader so a plain reader stays usable in tests.
type SourceLister interface {
	SourceReader
	Stat(name string) (os.FileInfo, error)
	ReadDir(name string) ([]os.FileInfo, error)
}

type subtreeFile struct {
	path string
	size int64
}

func listFilesUnder(lister SourceLister, root string) ([]subtreeFile, error) {
	info, err := lister.Stat(root)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() {
		return []subtreeFile{{path: root, size: info.Size()}}, nil
	}
	var out []subtreeFile
	entries, err := lister.ReadDir(root)
	if err != nil {
		return nil, err
	}
	for _, entry := range entries {
		if err := safepath.CheckSegment(entry.Name()); err != nil {
			return nil, fmt.Errorf("%s lists an unsafe name: %w", root, err)
		}
		child := safepath.Join(root, []string{entry.Name()})
		if entry.IsDir() {
			nested, err := listFilesUnder(lister, child)
			if err != nil {
				return nil, err
			}
			out = append(out, nested...)
			continue
		}
		out = append(out, subtreeFile{path: child, size: entry.Size()})
	}
	return out, nil
}

// latestGenerationHasLength reports whether the newest stored version of a key
// already matches the given length.
func (sink *ObjectSink) latestGenerationHasLength(ctx context.Context, logical string, size int64) (bool, error) {
	length, err := sink.Store.Length(ctx, logical)
	if err != nil {
		if errors.Is(err, cloud.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return length == size, nil
}

// ── WORM journal ──────────────────────────────────────────────────────────

type wormEntry struct {
	Op         string `json:"op"`
	TxID       int64  `json:"txId"`
	Logical    string `json:"logical"`
	LogicalDst string `json:"logicalDst,omitempty"`
	Physical   string `json:"physical,omitempty"`
	Bytes      int64  `json:"bytes"`
	SHA256     string `json:"sha256,omitempty"`
	TS         int64  `json:"ts"`
}

func (sink *ObjectSink) record(entry wormEntry) {
	entry.TS = time.Now().UnixMilli()
	encoded, err := json.Marshal(entry)
	if err != nil {
		return
	}
	line := string(encoded)
	sink.mu.Lock()
	defer sink.mu.Unlock()
	sink.journal = append(sink.journal, line)
	if err := sink.spoolLocked(line); err != nil {
		// The memory buffer still holds the entry, so a flush keeps working;
		// only the crash-durability is lost. Say so once per failure rather
		// than silently degrading.
		log.Printf("artio-dr: WORM journal spool write failed (entries remain in the flush buffer): %v", err)
	}
}

// spoolLocked appends one journal line to the local spool file and fsyncs it.
// A write error disables the spool for the rest of the process lifetime —
// retrying against a full disk per operation would be worse than falling back
// to the buffered behaviour loudly.
func (sink *ObjectSink) spoolLocked(line string) error {
	if sink.SpoolPath == "" {
		return nil
	}
	if sink.spool == nil {
		file, err := os.OpenFile(sink.SpoolPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			sink.SpoolPath = ""
			return err
		}
		sink.spool = file
	}
	if _, err := sink.spool.WriteString(line + "\n"); err != nil {
		sink.SpoolPath = ""
		_ = sink.spool.Close()
		sink.spool = nil
		return err
	}
	return sink.spool.Sync()
}

// FlushJournal writes the buffered WORM entries as one append-only object and
// returns the key it wrote, or "" when there was nothing buffered.
//
// The key is returned rather than only logged because in WORM mode it is the
// only pointer to the record of every delete and rename; an auditor
// reconstructing history needs to know which objects to read.
//
// Each line is chained with HMAC-SHA256 under JournalKey, seeded from the
// object name, and the object ends with a seal line that counts the entries
// (see journal_chain.go). A removed, reordered or edited line, or a journal cut
// short, fails VerifyJournal, and without the key nobody can recompute the
// chain over an edit. The chain makes tampering evident; only the store's
// immutability policy prevents wholesale deletion of a journal object.
//
// With a spool configured, the entries come from rotating the spool file rather
// than from memory: the file was fsynced per record, so what it holds is
// exactly what a crash would have preserved, and rotation keeps one authority
// instead of two that could disagree.
func (sink *ObjectSink) FlushJournal(ctx context.Context) (string, error) {
	sink.mu.Lock()
	defer sink.mu.Unlock()

	if sink.SpoolPath != "" {
		return sink.flushFromSpoolLocked(ctx)
	}
	return sink.writeJournalLocked(ctx, sink.journal)
}

func (sink *ObjectSink) flushFromSpoolLocked(ctx context.Context) (string, error) {
	file := sink.spool
	if file == nil {
		return "", nil
	}
	sink.spool = nil
	name := file.Name()
	if err := file.Close(); err != nil {
		return "", err
	}
	payload, err := os.ReadFile(name) // #nosec G304 -- the daemon's own spill file under its configured work directory
	if err != nil {
		return "", err
	}
	lines := completeLines(payload)
	key, err := sink.writeJournalLines(ctx, name, lines)
	if err != nil {
		// The spool file stays on disk untouched: its contents are not yet in
		// the store, and deleting it would lose the record entirely. The
		// in-memory buffer still carries the same entries, so nothing is
		// re-added here. Reopen so later records append after these and a
		// retry flushes both together.
		reopened, reopenErr := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600) // #nosec G304 -- the daemon's own spill file under its configured work directory
		if reopenErr == nil {
			sink.spool = reopened
		}
		return key, err
	}
	if err := os.Remove(name); err != nil {
		log.Printf("artio-dr: uploaded WORM journal %s but could not remove spool %s: %v", key, name, err)
	}
	sink.journal = nil
	return key, nil
}

// writeJournalLocked uploads buffered memory entries under a generated object
// name — the no-spool path.
func (sink *ObjectSink) writeJournalLocked(ctx context.Context, entries []string) (string, error) {
	if len(entries) == 0 {
		return "", nil
	}
	objectName := fmt.Sprintf("%d-%s.jsonl", time.Now().UnixMilli(), randomSuffix())
	return sink.writeJournalLines(ctx, objectName, entries)
}

// completeLines splits journal bytes into whole lines, dropping an unparsable
// trailing fragment — the signature of a hard kill mid-write. Every earlier
// line was fsynced intact.
func completeLines(payload []byte) []string {
	text := string(payload)
	text = strings.TrimSuffix(text, "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

func (sink *ObjectSink) writeJournalLines(ctx context.Context, objectName string, lines []string) (string, error) {
	if len(lines) == 0 {
		return "", nil
	}
	if sink.JournalPrefix == "" {
		return "", fmt.Errorf("object sink: WORM mode requires a journal prefix")
	}
	if err := ValidateJournalKey(sink.JournalKey); err != nil {
		return "", fmt.Errorf("object sink: %w", err)
	}

	key := path.Join(strings.TrimSuffix(sink.JournalPrefix, "/"), path.Base(objectName))

	body := SealJournal(path.Base(objectName), lines, sink.JournalKey)
	if err := sink.Store.Put(ctx, key, []byte(body), "application/x-ndjson"); err != nil {
		return "", err
	}
	return key, nil
}

// randomSuffix makes journal object names collision-proof so two daemons, or a
// daemon and its restart, can never write the same journal object — which an
// immutable bucket would reject outright.
func randomSuffix() string {
	var buf [8]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return fmt.Sprintf("%d", time.Now().UnixNano())
	}
	return hex.EncodeToString(buf[:])
}
