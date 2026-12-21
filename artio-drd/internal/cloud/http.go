package cloud

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/proxyenv"
)

// defaultHTTPClient is what every store in this package talks over when the
// caller names no client of its own.
//
// Deliberately without http.Client.Timeout. That deadline covers the whole
// exchange, the streaming of the body included, so it is not a timeout on a
// stalled transfer but a ceiling on transfer size: at a DR link's rate a
// five-minute deadline refuses any object that takes longer than five minutes
// to move, however healthily it is moving, and the daemon exists to move
// exactly those. A 1.1 GB dimension over a laptop's uplink is the case that
// found it.
//
// What is bounded instead is being stuck: how long the connection may take to
// establish, and how long the server may take to answer with a header once the
// request is out. Past that first byte, the operation's own context is what
// ends it — which is what the caller passes in and what a shutdown cancels.
func defaultHTTPClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy:                 proxyenv.Proxy,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   16,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   15 * time.Second,
		ExpectContinueTimeout: 5 * time.Second,
		ResponseHeaderTimeout: 2 * time.Minute,
	}}
}

// stallTimeout is how long a streamed body may go without delivering a byte
// before it is given up on. It replaces what http.Client.Timeout used to
// catch — a transfer that has stopped — without also catching one that is
// merely long.
const stallTimeout = 2 * time.Minute

// stallGuard fails a read that makes no progress, and never minds one that
// does. The timer is reset by every byte that arrives, so a body of any size
// may take as long as it honestly takes.
type stallGuard struct {
	body io.ReadCloser
	// after is how long without a byte is too long. A field rather than the
	// constant so a test need not wait the real one out.
	after time.Duration
	timer *time.Timer
	once  sync.Once
	// stalled is closed by the timer; a read that finds it closed reports
	// the stall rather than blocking on a connection nobody is feeding.
	stalled chan struct{}
}

// guardStall wraps a response body so a transfer that stops is not waited on
// forever. The caller closes what comes back, as it closed what went in.
func guardStall(body io.ReadCloser) io.ReadCloser {
	return guardStallAfter(body, stallTimeout)
}

func guardStallAfter(body io.ReadCloser, after time.Duration) io.ReadCloser {
	g := &stallGuard{body: body, after: after, stalled: make(chan struct{})}
	g.timer = time.AfterFunc(after, func() {
		close(g.stalled)
		// Closing the body is what unblocks a read already waiting on it.
		_ = body.Close()
	})
	return g
}

func (g *stallGuard) Read(p []byte) (int, error) {
	n, err := g.body.Read(p)
	if n > 0 {
		g.timer.Reset(g.after)
	}
	select {
	case <-g.stalled:
		return n, fmt.Errorf("cloud: the transfer delivered nothing for %s and was given up on", g.after)
	default:
	}
	return n, err
}

func (g *stallGuard) Close() error {
	g.once.Do(func() { g.timer.Stop() })
	return g.body.Close()
}
