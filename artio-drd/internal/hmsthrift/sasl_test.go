package hmsthrift

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	krbtypes "github.com/jcmturner/gokrb5/v8/types"
)

// The SASL state machine is driven against a fake acceptor that speaks the
// TSaslTransport wire format with a mock mechanism, so negotiation and
// post-handshake framing are covered without a KDC. Real GSSAPI token shapes
// are covered by the secure-hadoop acceptance fixture.

type saslAcceptor struct {
	listener net.Listener

	// initToken, when set, must be answered by a non-empty client OK.
	initToken []byte
	// serverProof is sent with COMPLETE when set.
	serverProof []byte
	// rejectWith makes the acceptor answer START with BAD carrying this text.
	rejectWith string

	gotMechanism atomicString
	gotInitToken []byte
}

type atomicString struct {
	value string
}

func (a *atomicString) Store(v string) { a.value = v }
func (a *atomicString) Load() string   { return a.value }

func startAcceptor(t *testing.T, acceptor *saslAcceptor) *saslAcceptor {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	acceptor.listener = listener
	go acceptor.serve()
	t.Cleanup(func() { _ = listener.Close() })
	return acceptor
}

func (a *saslAcceptor) addr() string { return a.listener.Addr().String() }

func (a *saslAcceptor) serve() {
	for {
		conn, err := a.listener.Accept()
		if err != nil {
			return
		}
		go a.handle(conn)
	}
}

func (a *saslAcceptor) handle(conn net.Conn) {
	defer conn.Close()

	status, payload, err := readSaslMessage(conn)
	if err != nil || status != saslStatusStart {
		return
	}
	a.gotMechanism.Store(string(payload))
	if a.rejectWith != "" {
		_ = writeSaslMessage(conn, saslStatusBad, []byte(a.rejectWith))
		return
	}
	if len(a.initToken) > 0 {
		if err := writeSaslMessage(conn, saslStatusOK, nil); err != nil {
			return
		}
		_, challenge, err := readSaslMessage(conn)
		if err != nil {
			return
		}
		a.gotInitToken = challenge
	}
	_ = writeSaslMessage(conn, saslStatusComplete, a.serverProof)
}

func mockInitToken(token []byte) func() ([]byte, krbtypes.EncryptionKey, error) {
	return func() ([]byte, krbtypes.EncryptionKey, error) { return token, krbtypes.EncryptionKey{}, nil }
}

func TestSASLHandshakeExchangesTokens(t *testing.T) {
	initToken := []byte{0x01, 0x02, 0x03}
	proof := []byte{0xAA, 0xBB}
	acceptor := startAcceptor(t, &saslAcceptor{initToken: initToken, serverProof: proof})

	conn, err := net.DialTimeout("tcp", acceptor.addr(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	framed, err := saslGSSAPIHandshake(conn, "GSSAPI", mockInitToken(initToken))
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	defer framed.Close()

	if got := acceptor.gotMechanism.Load(); got != "GSSAPI" {
		t.Fatalf("server saw mechanism %q, want GSSAPI", got)
	}
	if !bytes.Equal(acceptor.gotInitToken, initToken) {
		t.Fatalf("server saw init token %v, want %v", acceptor.gotInitToken, initToken)
	}
}

func TestSASLRejectionSurfacesServerMessage(t *testing.T) {
	acceptor := startAcceptor(t, &saslAcceptor{rejectWith: "GSSAPI initiation failed"})

	conn, err := net.DialTimeout("tcp", acceptor.addr(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	_, err = saslGSSAPIHandshake(conn, "GSSAPI", mockInitToken([]byte{1}))
	if err == nil || !strings.Contains(err.Error(), "GSSAPI initiation failed") {
		t.Fatalf("expected the server's rejection message, got %v", err)
	}
}

// failingWrites lets the first n writes through and fails the rest, standing in
// for the reset a refusing server's close sends under the client's token write.
type failingWrites struct {
	net.Conn
	n int
}

func (c *failingWrites) Write(p []byte) (int, error) {
	if c.n <= 0 {
		return 0, errors.New("write: broken pipe")
	}
	c.n--
	return c.Conn.Write(p)
}

// The refusal must win over the reset that can follow it: the server answers
// START with BAD and closes with the token unread, so the token write can fail
// with EPIPE while the BAD sits in the receive buffer. Deterministic version of
// the race TestSASLRejectionSurfacesServerMessage hits on a loaded Linux runner.
func TestSASLRejectionSurvivesResetUnderTokenWrite(t *testing.T) {
	acceptor := startAcceptor(t, &saslAcceptor{rejectWith: "GSSAPI initiation failed"})

	raw, err := net.DialTimeout("tcp", acceptor.addr(), time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer raw.Close()
	// START is two writes (header, mechanism); the token write fails.
	_, err = saslGSSAPIHandshake(&failingWrites{Conn: raw, n: 2}, "GSSAPI", mockInitToken([]byte{1}))
	if err == nil || !strings.Contains(err.Error(), "GSSAPI initiation failed") {
		t.Fatalf("expected the server's rejection message, got %v", err)
	}
}

func TestSASLHandshakeRejectsUnknownStatus(t *testing.T) {
	server, clientConn := net.Pipe()
	go func() {
		// Consume the START message first: net.Pipe is synchronous, so the
		// handshake's initial write blocks until it is read.
		status, _, err := readSaslMessage(server)
		if err != nil || status != saslStatusStart {
			return
		}
		if _, _, err := readSaslMessage(server); err != nil { // init token
			return
		}
		_ = writeSaslMessage(server, 9, nil)
	}()
	defer server.Close()
	defer clientConn.Close()
	if _, err := saslGSSAPIHandshake(clientConn, "GSSAPI", mockInitToken(nil)); err == nil ||
		!strings.Contains(err.Error(), "status 9") {
		t.Fatalf("expected unknown-status error, got %v", err)
	}
}

// startFramedFake serves SASL negotiation followed by a single framed Thrift
// call, proving both directions of the framing layer end to end.
func startFramedFake(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		status, _, err := readSaslMessage(conn)
		if err != nil || status != saslStatusStart {
			return
		}
		// The client-speaks-first flow sends its init token without waiting;
		// consume it before switching to post-handshake framing.
		if _, _, err := readSaslMessage(conn); err != nil {
			return
		}
		if err := writeSaslMessage(conn, saslStatusComplete, nil); err != nil {
			return
		}

		var header [4]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(header[:]))
		if _, err := io.ReadFull(conn, body); err != nil {
			return
		}
		r := &reader{src: bytes.NewReader(body)}
		method, _, err := r.readMessageBegin()
		if err != nil {
			return
		}
		w := replyHeader(method)
		w.writeFieldBegin(typeStruct, 0)
		w.writeFieldBegin(typeI64, 1)
		w.writeI64(777)
		w.writeFieldStop()
		w.writeFieldStop()
		response := make([]byte, 4+len(w.buf))
		binary.BigEndian.PutUint32(response, uint32(len(w.buf)))
		copy(response[4:], w.buf)
		_, _ = conn.Write(response)
	}()
	return listener.Addr().String()
}

func TestFramedCallOverSASLTransport(t *testing.T) {
	client := NewClient(startFramedFake(t), 5*time.Second)
	client.conn = nil // ensure we drive the transport explicitly below

	conn, err := net.DialTimeout("tcp", client.addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	framed, err := saslGSSAPIHandshake(conn, "GSSAPI", mockInitToken(nil))
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	client.mu.Lock()
	client.conn = framed
	client.mu.Unlock()
	defer client.Close()

	id, err := client.CurrentNotificationEventID(context.Background())
	if err != nil {
		t.Fatalf("framed call over SASL transport: %v", err)
	}
	if id != 777 {
		t.Fatalf("id = %d, want 777", id)
	}
}

func TestFrameConnRoundTripsLargePayload(t *testing.T) {
	payload := bytes.Repeat([]byte("frame-payload-"), 100)

	server, clientConn := net.Pipe()
	go func() {
		defer server.Close()
		var header [4]byte
		if _, err := io.ReadFull(server, header[:]); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(header[:]))
		if _, err := io.ReadFull(server, body); err != nil {
			return
		}
		response := make([]byte, 4+len(payload))
		binary.BigEndian.PutUint32(response, uint32(len(payload)))
		copy(response[4:], payload)
		_, _ = server.Write(response)
	}()

	framed := newSASLFrameConn(clientConn, layerNone, nil)
	defer framed.Close()
	if n, err := framed.Write(payload); err != nil || n != len(payload) {
		t.Fatalf("write: n=%d err=%v", n, err)
	}
	// Contract: nothing hits the wire until Flush frames the buffer.
	if err := framed.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	read, err := io.ReadAll(io.LimitReader(framed, int64(len(payload))))
	if err != nil && !strings.Contains(err.Error(), "closed") {
		t.Fatalf("read: %v", err)
	}
	if !bytes.Equal(read, payload) {
		t.Fatal("round-tripped frame differs")
	}
}

func TestFrameConnRejectsImplausibleLength(t *testing.T) {
	server, clientConn := net.Pipe()
	go func() {
		huge := make([]byte, 4)
		binary.BigEndian.PutUint32(huge, 2<<30)
		_, _ = server.Write(huge)
	}()
	defer clientConn.Close()
	defer server.Close()

	framed := newSASLFrameConn(clientConn, layerNone, nil)
	defer framed.Close()
	buf := make([]byte, 16)
	if _, err := framed.Read(buf); err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("expected oversized frame refusal, got %v", err)
	}
}

func TestReplaceSPNHost(t *testing.T) {
	got := replaceSPNHost("hive/_HOST@EXAMPLE.COM", "MetaStore-01.internal")
	if want := "hive/metastore-01.internal@EXAMPLE.COM"; got != want {
		t.Fatalf("spn = %q, want %q", got, want)
	}
	if got := replaceSPNHost("hive/fixed@REALM", "other"); got != "hive/fixed@REALM" {
		t.Fatalf("spn without wildcard changed: %q", got)
	}
}

func TestNewKerberosClientRequiresCredentialsAndPrincipal(t *testing.T) {
	if _, err := NewKerberosClient("h:1", time.Second, nil, ""); err == nil {
		t.Fatal("expected missing kerberos client to fail")
	}
}
