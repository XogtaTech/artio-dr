package hmsstream

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/acid"
)

var ErrAlreadyExists = errors.New("HMS object already exists")
var ErrNoSuchObject = errors.New("HMS object does not exist")
var ErrUnsupportedEvent = errors.New("HMS adapter does not support event type")

// SkipReason says why the sink passed over an event.
type SkipReason string

const (
	SkipOutOfScope  SkipReason = "out-of-scope"
	SkipACID        SkipReason = "acid"
	SkipUnsupported SkipReason = "unsupported"
	// SkipUnsafeLocation: a location the rewrite owns carries a path that
	// would step outside the target prefix (a dot segment, an empty segment,
	// percent-encoded traversal, double encoding, an escape). The event is
	// refused — never replayed with that location — and recorded.
	SkipUnsafeLocation SkipReason = "unsafe-location"
)

type ReplayRequest struct {
	Event         Event
	RewrittenBody string
}

// Scope decides whether a metadata object belongs on DR at all. It mirrors the
// PathFilter contract so the SAME filter configuration governs both planes:
// an HDFS folder excluded from data sync must not have its tables replayed
// into the DR metastore either. Paths arrive in the synthetic
// /db/table/partition namespace, exactly the form the engine uses.
type Scope interface {
	ShouldReplicate(path string) bool
}

type Replayer interface {
	Supports(EventType) bool
	Apply(context.Context, ReplayRequest) error
}

type MetadataSink struct {
	Rewrite  LocationRewrite
	Replayer Replayer
	// Scope is nil for an exact mirror: every event replays.
	Scope Scope
	// ACID, when set, withholds every event about a Hive transactional table.
	// The same guard is handed to the file stream, so a table found here is
	// not copied there either.
	ACID *acid.Guard
	// OnUnsupported fires once per in-scope event this tier cannot replay
	// (functions, constraints, column statistics, vendor events), labelled by
	// event type. Optional; it feeds artio_dr_metadata_events_unsupported_total.
	OnUnsupported func(eventType string)
	// Logf receives the rate-limited unsupported-event warning. Defaults to
	// log.Printf.
	Logf func(format string, args ...any)
	// OnSkip fires for every event the sink passes over rather than replays —
	// outside the scope, a Hive ACID table, or a type this tier cannot replay
	// — with the reason. Optional; it feeds the per-dataset recovery-readiness
	// record, which is what tells an operator that a caught-up standby still
	// lacks a change a dataset needs. Events that carry nothing to replay
	// (INSERT, transaction events) and replays found already applied do not
	// fire it.
	OnSkip func(event Event, reason SkipReason)

	replayed    atomic.Uint64
	ignored     atomic.Uint64
	filtered    atomic.Uint64
	unsupported atomic.Uint64
	unsafe      atomic.Uint64

	warnMu sync.Mutex
	warned map[string]unsupportedWarning
}

// unsupportedWarning tracks one event type's log line so a metastore emitting
// thousands of statistics events writes a line every few minutes, not one per
// event.
type unsupportedWarning struct {
	at         time.Time
	suppressed uint64
}

const unsupportedWarnInterval = 10 * time.Minute

func (sink *MetadataSink) Handle(ctx context.Context, event Event) error {
	if sink.Replayer == nil {
		return errors.New("HMS metadata replayer is required")
	}
	if !sink.InScope(event) {
		sink.filtered.Add(1)
		sink.skipped(event, SkipOutOfScope)
		return nil
	}
	if !event.Replayable() {
		sink.ignored.Add(1)
		return nil
	}
	if sink.acidExcluded(event) {
		sink.ACID.SkipMetadataEvent()
		sink.skipped(event, SkipACID)
		return nil
	}
	if event.Type == EventOther || !sink.Replayer.Supports(event.Type) {
		sink.skipUnsupported(event)
		return nil
	}
	rewritten, err := sink.Rewrite.RewriteBody(event.MessageBody)
	if err != nil {
		// Refused, not replayed and not retried: the same body would be
		// refused again, and stopping the stream on it would hand anyone able
		// to create a table on the primary a way to halt DR metadata. The
		// skip is recorded against the dataset, so readiness reports it.
		sink.unsafe.Add(1)
		sink.skipped(event, SkipUnsafeLocation)
		logf := sink.Logf
		if logf == nil {
			logf = log.Printf
		}
		logf("artio-dr: WARNING HMS event %d (%s on %s) is not replayed: %v. The DR metastore "+
			"will not have this change; it is recorded as %s for recovery readiness.",
			event.EventID, event.Type, event.ScopePath(), err, SkipUnsafeLocation)
		return nil
	}
	request := ReplayRequest{Event: event, RewrittenBody: rewritten}
	if err := sink.Replayer.Apply(ctx, request); err != nil {
		if errors.Is(err, ErrAlreadyExists) || errors.Is(err, ErrNoSuchObject) {
			sink.ignored.Add(1)
			return nil
		}
		if errors.Is(err, ErrUnsupportedEvent) {
			sink.skipUnsupported(event)
			return nil
		}
		return fmt.Errorf("replay %s HMS event %d: %w", event.Type, event.EventID, err)
	}
	sink.replayed.Add(1)
	return nil
}

// acidExcluded reports whether the event concerns a Hive transactional table,
// recording the table with the guard when this event is the one that says so.
// The table object is read from the body, so an ALTER TABLE that sets
// transactional=true excludes the table from that event on — the ALTER itself
// is not replayed, and the DR copy keeps its last non-transactional definition.
func (sink *MetadataSink) acidExcluded(event Event) bool {
	if sink.ACID == nil {
		return false
	}
	if table, ok := acid.TableFromEvent(event.MessageBody); ok && table.Transactional {
		database, name := table.Database, table.Name
		if database == "" {
			database = event.Database
		}
		if name == "" {
			name = event.Table
		}
		sink.ACID.MarkTable(database, name, table.Location, table.Properties)
		if event.Table != "" && (database != event.Database || name != event.Table) {
			// A rename carries the old name on the envelope and the new one in
			// the object; both must stay excluded.
			sink.ACID.MarkTable(event.Database, event.Table, table.Location, table.Properties)
		}
		return true
	}
	return event.Table != "" && sink.ACID.Excluded(event.Database, event.Table)
}

// skipUnsupported passes over an event this tier cannot replay rather than
// stopping the stream on it. The watermark still advances past it, so the
// event is gone for good: the count and the warning are the record that the
// DR metastore is missing it.
func (sink *MetadataSink) skipped(event Event, reason SkipReason) {
	if sink.OnSkip != nil {
		sink.OnSkip(event, reason)
	}
}

func (sink *MetadataSink) skipUnsupported(event Event) {
	sink.unsupported.Add(1)
	sink.skipped(event, SkipUnsupported)
	label := string(event.Type)
	if sink.OnUnsupported != nil {
		sink.OnUnsupported(label)
	}
	name := label
	if event.Type == EventOther && event.RawType != "" {
		name = event.RawType
	}
	now := time.Now()
	sink.warnMu.Lock()
	if sink.warned == nil {
		sink.warned = map[string]unsupportedWarning{}
	}
	last, seen := sink.warned[name]
	if seen && now.Sub(last.at) < unsupportedWarnInterval {
		last.suppressed++
		sink.warned[name] = last
		sink.warnMu.Unlock()
		return
	}
	sink.warned[name] = unsupportedWarning{at: now}
	sink.warnMu.Unlock()
	logf := sink.Logf
	if logf == nil {
		logf = log.Printf
	}
	logf("artio-dr: WARNING HMS event %d (%s on %s) is not replayed: this tier does not "+
		"support %s events, so the DR metastore will not have this change. Skipped, not "+
		"stopped; %d more %s events were skipped since the last warning. Counted in "+
		"artio_dr_metadata_events_unsupported_total.",
		event.EventID, name, event.ScopePath(), name, last.suppressed, name)
}

// InScope reports whether the event's object lies inside the configured DR
// scope, testing /db[/table[/partition]] against the shared filter.
//
// Scope runs BEFORE capability checks deliberately, so an out-of-scope event
// is counted as filtered rather than as unsupported.
func (sink *MetadataSink) InScope(event Event) bool {
	return sink.Scope == nil || sink.Scope.ShouldReplicate(event.ScopePath())
}

func (sink *MetadataSink) Replayed() uint64 { return sink.replayed.Load() }
func (sink *MetadataSink) Ignored() uint64  { return sink.ignored.Load() }
func (sink *MetadataSink) Filtered() uint64 { return sink.filtered.Load() }

// Unsupported counts in-scope events skipped because this tier cannot replay
// them.
func (sink *MetadataSink) Unsupported() uint64 { return sink.unsupported.Load() }

// UnsafeLocations counts events refused because a location the rewrite owns
// was unsafe (SkipUnsafeLocation).
func (sink *MetadataSink) UnsafeLocations() uint64 { return sink.unsafe.Load() }
