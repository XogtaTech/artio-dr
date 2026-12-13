package replication

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/xogtatech/artio-dr/artio-drd/internal/acid"
	"github.com/xogtatech/artio-dr/artio-drd/internal/hdfsclient"
	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

type OperationKind string

const (
	OperationCopy        OperationKind = "COPY"
	OperationDelete      OperationKind = "DELETE"
	OperationRename      OperationKind = "RENAME"
	OperationMkdir       OperationKind = "MKDIR"
	OperationSubtreeSync OperationKind = "SUBTREE_SYNC"
	OperationSetAttrs    OperationKind = "SET_ATTRS"
)

type Operation struct {
	TxID       int64
	Kind       OperationKind
	SourcePath string
	DestPath   string
	FileSize   int64
}

type OperationSink interface {
	Apply(context.Context, Operation) error
}

type OperationHandler struct {
	Filter *PathFilter
	Sink   OperationSink

	// Concurrency is how many operations of one batch may run at once.
	// Operations on the same path always run in event order; SUBTREE_SYNC acts
	// as a barrier because its file set is only known at execution time. Zero
	// or one keeps strictly serial application.
	Concurrency int

	// Stat consults the primary when an inotify CREATE arrives with an unknown
	// inode kind, so a directory is told from a file by fact rather than by the
	// looksLikeDirectory filename guess. Optional: without it the heuristic
	// applies.
	Stat func(string) (os.FileInfo, error)

	// Observer receives per-operation outcomes. Optional.
	Observer Observer

	// ACID withholds every in-scope path that belongs to a Hive transactional
	// table: under a location the metadata stream has recorded, or inside a
	// base_/delta_/delete_delta_ directory. Optional; nil copies everything.
	ACID *acid.Guard
}

func (handler OperationHandler) Handle(ctx context.Context, batch hdfsclient.EventBatch) error {
	operations, err := handler.Prepare(batch)
	if err != nil {
		return err
	}
	return handler.execute(ctx, operations)
}

// Prepare decodes and translates a batch without applying it, for callers that
// want the operations before they run — the delay buffer holds them for a
// window, and coalescing needs them as operations rather than raw events.
func (handler OperationHandler) Prepare(batch hdfsclient.EventBatch) ([]Operation, error) {
	if handler.Sink == nil {
		return nil, fmt.Errorf("operation sink is required")
	}
	var operations []Operation
	for _, raw := range batch.Events {
		event, err := hdfs.DecodeInotifyEvent(hdfs.InotifyEvent{Type: raw.Type, Contents: raw.Contents})
		if err != nil {
			return nil, err
		}
		if operation := handler.Translate(batch.TxID, event); operation != nil {
			operations = append(operations, *operation)
		}
	}
	return operations, nil
}

// Execute applies a prepared list of operations through the same executor
// Handle uses, exposed for callers that build operations directly.
func (handler OperationHandler) Execute(ctx context.Context, operations []Operation) error {
	return handler.execute(ctx, operations)
}

// execute applies a batch's operations, honouring per-path ordering while
// running independent paths concurrently up to Concurrency workers.
//
// Dependencies are computed up front as a DAG over paths: each operation waits
// for the previous operation on each of its paths. A SUBTREE_SYNC additionally
// becomes a barrier — later operations depend on it, and it depends on
// everything before it — because the subtree it will copy can contain any path
// already seen, so no cheaper dependency captures the ordering it must keep.
func (handler OperationHandler) execute(ctx context.Context, operations []Operation) error {
	concurrency := handler.Concurrency
	if concurrency < 1 {
		concurrency = 1
	}
	// Decorated once so the serial path and the DAG report alike.
	sink := observingSink{inner: handler.Sink, observer: observe(handler.Observer)}
	if concurrency == 1 || len(operations) < 2 {
		for i := range operations {
			if err := sink.Apply(ctx, operations[i]); err != nil {
				return fmt.Errorf("apply %s for txid %d: %w",
					operations[i].Kind, operations[i].TxID, err)
			}
		}
		return nil
	}
	return executeDAG(ctx, sink, operations, concurrency)
}

// observingSink reports each operation's outcome without the sinks knowing.
type observingSink struct {
	inner    OperationSink
	observer Observer
}

func (s observingSink) Apply(ctx context.Context, operation Operation) error {
	err := s.inner.Apply(ctx, operation)
	status := "OK"
	if err != nil {
		status = "FAILED"
	}
	s.observer.OperationApplied(string(operation.Kind), status)
	return err
}

type execNode struct {
	operation Operation
	// remaining counts unfinished dependencies. Touched from multiple worker
	// goroutines when two predecessors finish together, so all access is
	// atomic.
	remaining  int64
	dependents []*execNode
}

func opPaths(operation Operation) []string {
	switch operation.Kind {
	case OperationRename:
		return []string{operation.SourcePath, operation.DestPath}
	case OperationMkdir:
		return []string{operation.DestPath}
	default:
		return []string{operation.SourcePath}
	}
}

func executeDAG(ctx context.Context, sink OperationSink, operations []Operation, workers int) error {
	nodes := make([]*execNode, len(operations))
	lastByPath := make(map[string]*execNode)
	var barriers []*execNode
	for i := range operations {
		node := &execNode{operation: operations[i]}
		seen := map[*execNode]bool{}
		addDependency := func(dep *execNode) {
			if dep == nil || seen[dep] {
				return
			}
			seen[dep] = true
			dep.dependents = append(dep.dependents, node)
			node.remaining++
		}
		paths := opPaths(node.operation)
		for _, p := range paths {
			addDependency(lastByPath[p])
		}
		if node.operation.Kind == OperationSubtreeSync {
			// A subtree's file set is unknown until it runs, so it conservatively
			// waits for every operation before it in the batch.
			for _, earlier := range nodes[:i] {
				addDependency(earlier)
			}
			barriers = append(barriers, node)
		} else {
			// Everything after a barrier waits for it; ordinary operations only
			// chain on their own paths.
			for _, barrier := range barriers {
				addDependency(barrier)
			}
		}
		for _, p := range paths {
			lastByPath[p] = node
		}
		nodes[i] = node
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ready := make(chan *execNode, len(nodes))
	pending := int64(len(nodes))
	var firstErr error
	var errMu sync.Mutex

	// Roots are enqueued before any worker starts: a worker's decrement of a
	// dependent counter must never race this read of node.remaining.
	for _, node := range nodes {
		if node.remaining == 0 {
			ready <- node
		}
	}

	var wg sync.WaitGroup
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for node := range ready {
				if err := sink.Apply(ctx, node.operation); err != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("apply %s for txid %d: %w",
							node.operation.Kind, node.operation.TxID, err)
					}
					errMu.Unlock()
					cancel()
				}
				for _, dependent := range node.dependents {
					if atomic.AddInt64(&dependent.remaining, -1) == 0 {
						ready <- dependent
					}
				}
				if atomic.AddInt64(&pending, -1) == 0 {
					close(ready)
				}
			}
		}()
	}
	wg.Wait()

	errMu.Lock()
	defer errMu.Unlock()
	return firstErr
}

func (handler OperationHandler) Translate(txID int64, event hdfs.DecodedInotifyEvent) *Operation {
	filter := handler.Filter
	if event.Kind == hdfs.InotifyEventRename {
		sourceIncluded := filter.ShouldReplicate(event.Path)
		destinationIncluded := filter.ShouldReplicate(event.DestPath)
		// Hive commits an ACID write by renaming a staged delta_ directory
		// into the table, so either end being ACID withholds the rename.
		if (sourceIncluded && handler.ACID.SkipPath(event.Path)) ||
			(destinationIncluded && handler.ACID.SkipPath(event.DestPath)) {
			return nil
		}
		switch {
		case sourceIncluded && destinationIncluded:
			return &Operation{TxID: txID, Kind: OperationRename, SourcePath: event.Path, DestPath: event.DestPath, FileSize: -1}
		case !sourceIncluded && destinationIncluded:
			return &Operation{TxID: txID, Kind: OperationSubtreeSync, SourcePath: event.DestPath, FileSize: -1}
		case sourceIncluded && !destinationIncluded:
			return &Operation{TxID: txID, Kind: OperationDelete, SourcePath: event.Path, FileSize: -1}
		default:
			return nil
		}
	}
	if !filter.ShouldReplicate(event.Path) || handler.ACID.SkipPath(event.Path) {
		return nil
	}
	switch event.Kind {
	case hdfs.InotifyEventClose, hdfs.InotifyEventTruncate:
		return &Operation{TxID: txID, Kind: OperationCopy, SourcePath: event.Path, FileSize: event.FileSize}
	case hdfs.InotifyEventUnlink:
		return &Operation{TxID: txID, Kind: OperationDelete, SourcePath: event.Path, FileSize: -1}
	case hdfs.InotifyEventMetadata:
		return &Operation{TxID: txID, Kind: OperationSetAttrs, SourcePath: event.Path, FileSize: -1}
	case hdfs.InotifyEventCreate:
		if event.INodeKind == hdfs.InotifyINodeDirectory {
			return &Operation{TxID: txID, Kind: OperationMkdir, DestPath: event.Path, FileSize: -1}
		}
		if event.INodeKind == hdfs.InotifyINodeUnknown {
			return handler.translateUnknownCreate(txID, event)
		}
	}
	return nil
}

// translateUnknownCreate decides what an unknown-kind CREATE is.
//
// Asking the primary is authoritative: a file returns nil (its CLOSE will copy
// it), a directory becomes a MKDIR, and a path already gone needs nothing. The
// filename heuristic below only runs when the primary cannot be asked — an
// extension-less file still misclassifies there, but as a harmless MKDIR rather
// than a lost file, since the CLOSE copy creates its parent directories anyway.
func (handler OperationHandler) translateUnknownCreate(txID int64, event hdfs.DecodedInotifyEvent) *Operation {
	mkdir := &Operation{TxID: txID, Kind: OperationMkdir, DestPath: event.Path, FileSize: -1}
	if handler.Stat != nil {
		info, err := handler.Stat(event.Path)
		switch {
		case err == nil:
			if info.IsDir() {
				return mkdir
			}
			return nil
		case os.IsNotExist(err):
			return nil
		}
	}
	if looksLikeDirectory(event.Path) {
		return mkdir
	}
	return nil
}

func looksLikeDirectory(path string) bool {
	lastSlash := strings.LastIndex(path, "/")
	leaf := path
	if lastSlash >= 0 {
		leaf = path[lastSlash+1:]
	}
	return strings.Contains(leaf, "=") || !strings.Contains(leaf, ".")
}
