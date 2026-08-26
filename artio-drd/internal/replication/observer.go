package replication

import "time"

// Observer receives what the dashboard needs to draw. It is an interface so
// this package keeps no dependency on the metrics registry, and nil-safe so
// tests and embedders can leave it unset.
//
// Only what the Go tier can state as fact appears here. Audit and catch-up
// series belong to the Java tier and are left absent rather than reported as
// zero, since a zero is indistinguishable from a healthy silence.
type Observer interface {
	// BatchApplied reports one batch of operations and how long it took.
	// status is OK or FAILED.
	BatchApplied(status string, duration time.Duration)
	// OperationApplied reports one operation, by kind and OK/FAILED.
	OperationApplied(kind, status string)
	// BytesTransferred reports payload bytes written to a named sink.
	BytesTransferred(sink string, count int64)
	// CaughtUp marks a poll pass that completed without error.
	CaughtUp(at time.Time)
	// TxidsBehind reports Hadoop's own estimate of how far behind the
	// NameNode's current state this stream is, or -1 when it cannot be
	// produced. Only its trend carries meaning; see the metric's help.
	TxidsBehind(estimate int64)
}

// observe returns the observer or a no-op, so call sites need no nil check.
func observe(o Observer) Observer {
	if o == nil {
		return noopObserver{}
	}
	return o
}

type noopObserver struct{}

func (noopObserver) BatchApplied(string, time.Duration) {}
func (noopObserver) OperationApplied(string, string)    {}
func (noopObserver) BytesTransferred(string, int64)     {}
func (noopObserver) CaughtUp(time.Time)                 {}
func (noopObserver) TxidsBehind(int64)                  {}
