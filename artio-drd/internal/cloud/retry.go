package cloud

import (
	"fmt"
	"net/http"
	"time"
)

// statusErrorFunc renders a non-success response as an error. S3 and Azure
// report failures differently — an XML body versus an x-ms-error-code header —
// so the retry loop takes the renderer rather than guessing.
type statusErrorFunc func(method, key string, resp *http.Response) error

// sendWithRetry performs a request, retrying transient failures with
// exponential backoff.
//
// Only requests whose body can be replayed are retried, and only for conditions
// that are actually transient: retrying a 403 just multiplies a permissions
// error, and 404 is deliberately absent because callers treat absence as an
// answer rather than a failure.
func sendWithRetry(client *http.Client, req *http.Request, key string,
	maxAttempts int, base time.Duration, renderError statusErrorFunc) (*http.Response, error) {

	var lastErr error
	wait := base

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		clone, err := replayRequest(req)
		if err != nil {
			return nil, err
		}
		resp, err := client.Do(clone)
		if err == nil && !retriableStatus(resp.StatusCode) {
			return resp, nil
		}
		if err != nil {
			lastErr = fmt.Errorf("cloud: %s %s: %w", req.Method, key, err)
		} else {
			lastErr = renderError(req.Method, key, resp)
			_ = resp.Body.Close()
		}
		if attempt == maxAttempts {
			break
		}
		select {
		case <-req.Context().Done():
			return nil, req.Context().Err()
		case <-time.After(wait):
		}
		wait *= 2
	}
	return nil, fmt.Errorf("%w (after %d attempts)", lastErr, maxAttempts)
}

// retriableStatus covers throttling and server-side faults. Azure signals
// throttling with 503 ServerBusy and 500 OperationTimedOut where S3 sends 503
// SlowDown, so the same set serves both.
func retriableStatus(status int) bool {
	switch status {
	case http.StatusTooManyRequests, // 429 — Azure TooManyRequests
		http.StatusInternalServerError, // 500 — Azure OperationTimedOut
		http.StatusBadGateway,          // 502
		http.StatusServiceUnavailable,  // 503 — S3 SlowDown, Azure ServerBusy
		http.StatusGatewayTimeout:      // 504
		return true
	default:
		return false
	}
}

// replayRequest rebuilds a request so a retry sends the same signed bytes.
func replayRequest(req *http.Request) (*http.Request, error) {
	clone := req.Clone(req.Context())
	if req.GetBody != nil {
		body, err := req.GetBody()
		if err != nil {
			return nil, fmt.Errorf("cloud: rewind body: %w", err)
		}
		clone.Body = body
	}
	return clone, nil
}
