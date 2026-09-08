package hmsthrift

import "fmt"

// AppError is an error the metastore itself reported: the call reached it, it
// was decoded, and the answer was a refusal.
//
// Callers care about the difference. A transport error means the metastore may
// be gone and the connection is worth re-establishing; an AppError means the
// metastore is healthy and this particular call will fail the same way on
// every retry. The replication daemon backs off differently for each, and the
// live probe uses it to say whether a metastore is serving at all.
type AppError struct {
	Code    int
	Message string
}

func (e *AppError) Error() string {
	return fmt.Sprintf("hmsthrift: metastore returned an application error (code %d): %s", e.Code, e.Message)
}
