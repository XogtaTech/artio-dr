package cloud

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The default client must not put a deadline on the whole exchange: that is
// not a timeout on a stalled transfer but a ceiling on how large an object
// this daemon can move, and moving large objects is what it is for.
func TestDefaultHTTPClientHasNoWholeRequestDeadline(t *testing.T) {
	c := defaultHTTPClient()
	if c.Timeout != 0 {
		t.Fatalf("the default client caps every request at %s, which caps object size", c.Timeout)
	}
	tr, ok := c.Transport.(*http.Transport)
	if !ok {
		t.Fatal("the default client has no transport of its own")
	}
	if tr.ResponseHeaderTimeout == 0 || tr.TLSHandshakeTimeout == 0 {
		t.Fatal("nothing bounds how long the server may take to answer")
	}
}

// A body that keeps delivering is never given up on, however long it takes.
func TestStallGuardLetsASlowBodyFinish(t *testing.T) {
	r := guardStall(io.NopCloser(strings.NewReader(strings.Repeat("x", 4096))))
	defer r.Close()
	body, err := io.ReadAll(r)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if len(body) != 4096 {
		t.Fatalf("%d bytes", len(body))
	}
}

// A body that stops is. The guard is what http.Client.Timeout used to do,
// without the ceiling on size.
func TestStallGuardGivesUpOnABodyThatStops(t *testing.T) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "8")
		_, _ = w.Write([]byte("ab"))
		w.(http.Flusher).Flush()
		<-release // and then nothing, ever
	}))
	defer srv.Close()
	defer close(release)

	resp, err := srv.Client().Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	g := guardStallAfter(resp.Body, 50*time.Millisecond)
	defer g.Close()
	_, err = io.ReadAll(g)
	if err == nil {
		t.Fatal("a body that stopped was read to the end")
	}
	if !strings.Contains(err.Error(), "delivered nothing") && !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Logf("gave up with: %v", err)
	}
}
