package hmsthrift

import (
	"net"
	"testing"
	"time"
)

type saslReply struct {
	status  byte
	payload []byte
}

// TestAcceptorProofIsAcknowledged pins the client's answer to an AP_REP.
//
// When the acceptor returns its proof, the Kerberos context is established and
// the mechanism has no further token to emit — but the exchange is not over.
// The client still owes a zero-length OK, and the server blocks on it before
// proposing the security layer. Answering with silence deadlocks both ends:
// the client loops back to read, the server waits to be answered, and the
// failure surfaces as a read timeout with no protocol error to point at.
func TestAcceptorProofIsAcknowledged(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = listener.Close() })

	replies := make(chan saslReply, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		if status, _, err := readSaslMessage(conn); err != nil || status != saslStatusStart {
			return
		}
		if _, _, err := readSaslMessage(conn); err != nil { // the client's AP_REQ
			return
		}
		// An acceptor proof: an ASN.1 Kerberos application tag, deliberately
		// not the "05 04" header that marks the security-layer wrap token, so
		// this exercises the proof branch rather than layer negotiation.
		if err := writeSaslMessage(conn, saslStatusOK, []byte{0x6f, 0x07, 0x01, 0x02}); err != nil {
			return
		}
		status, payload, err := readSaslMessage(conn)
		if err != nil {
			return
		}
		replies <- saslReply{status: status, payload: payload}
		_ = writeSaslMessage(conn, saslStatusComplete, nil)
	}()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	framed, err := saslGSSAPIHandshake(conn, "GSSAPI", mockInitToken([]byte("ap-req")))
	if err != nil {
		t.Fatalf("handshake stalled on the acceptor proof: %v", err)
	}
	defer framed.Close()

	select {
	case got := <-replies:
		if got.status != saslStatusOK {
			t.Fatalf("answered proof with status %d, want OK (%d)", got.status, saslStatusOK)
		}
		if len(got.payload) != 0 {
			t.Fatalf("answered proof with a %d-byte payload, want zero-length", len(got.payload))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("client never answered the acceptor proof")
	}
}
