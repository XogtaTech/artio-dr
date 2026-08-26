package hmsstream

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
)

var ErrAlreadyExists = errors.New("HMS object already exists")
var ErrNoSuchObject = errors.New("HMS object does not exist")
var ErrUnsupportedEvent = errors.New("HMS adapter does not support event type")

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
	Scope    Scope
	replayed atomic.Uint64
	ignored  atomic.Uint64
	filtered atomic.Uint64
}

func (sink *MetadataSink) Handle(ctx context.Context, event Event) error {
	if sink.Replayer == nil {
		return errors.New("HMS metadata replayer is required")
	}
	if !sink.InScope(event) {
		sink.filtered.Add(1)
		return nil
	}
	if event.Type == EventOther {
		return fmt.Errorf("%w %q", ErrUnsupportedEvent, event.RawType)
	}
	if !event.Replayable() {
		sink.ignored.Add(1)
		return nil
	}
	if !sink.Replayer.Supports(event.Type) {
		return fmt.Errorf("%w %s", ErrUnsupportedEvent, event.Type)
	}
	request := ReplayRequest{Event: event, RewrittenBody: sink.Rewrite.RewriteBody(event.MessageBody)}
	if err := sink.Replayer.Apply(ctx, request); err != nil {
		if errors.Is(err, ErrAlreadyExists) || errors.Is(err, ErrNoSuchObject) {
			sink.ignored.Add(1)
			return nil
		}
		return fmt.Errorf("replay %s HMS event %d: %w", event.Type, event.EventID, err)
	}
	sink.replayed.Add(1)
	return nil
}

// InScope reports whether the event's object lies inside the configured DR
// scope, testing /db[/table[/partition]] against the shared filter.
//
// Scope runs BEFORE capability checks deliberately: an unknown vendor event
// about a table nobody asked to replicate must not stop checkpointing — it is
// out of scope, not a failure. Inside scope, unknown types still fail closed.
func (sink *MetadataSink) InScope(event Event) bool {
	return sink.Scope == nil || sink.Scope.ShouldReplicate(event.ScopePath())
}

func (sink *MetadataSink) Replayed() uint64 { return sink.replayed.Load() }
func (sink *MetadataSink) Ignored() uint64  { return sink.ignored.Load() }
func (sink *MetadataSink) Filtered() uint64 { return sink.filtered.Load() }
