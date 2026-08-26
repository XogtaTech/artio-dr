package replication

import (
	"context"
	"errors"
	"fmt"
)

type FanoutSink struct {
	Sinks []OperationSink

	// Routes selects which paths reach which sink, positionally against
	// Sinks. A nil entry, or a shorter slice, sends everything in scope to
	// that sink — which is what every deployment did before routing existed.
	//
	// Overlap is the point rather than a hazard: one tree can go to an object
	// store for archival and to the DR cluster for failover at once, which is
	// two entries naming the same paths.
	Routes []*PathFilter
}

func (fanout FanoutSink) Apply(ctx context.Context, operation Operation) error {
	if len(fanout.Sinks) == 0 {
		return errors.New("at least one operation sink is required")
	}
	for index, sink := range fanout.Sinks {
		if sink == nil {
			return fmt.Errorf("operation sink %d is nil", index)
		}
		if !fanout.routes(index, operation) {
			continue
		}
		if err := sink.Apply(ctx, operation); err != nil {
			return fmt.Errorf("operation sink %d: %w", index, err)
		}
	}
	return nil
}

// routes reports whether a sink takes this operation.
//
// A rename is offered to a sink that holds EITHER side. Moving a file between
// two trees that route to different targets is a copy on one and a delete on
// the other, and the sink that holds only the source must still learn the file
// left — dropping it there would leave a copy the primary no longer has.
func (fanout FanoutSink) routes(index int, operation Operation) bool {
	if index >= len(fanout.Routes) {
		return true
	}
	route := fanout.Routes[index]
	if route == nil {
		return true
	}
	for _, path := range opPaths(operation) {
		if path == "" {
			continue
		}
		if route.ShouldReplicate(path) {
			return true
		}
	}
	return false
}
