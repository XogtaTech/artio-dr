package hmsthrift

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/jcmturner/gokrb5/v8/iana/etypeID"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	krbtypes "github.com/jcmturner/gokrb5/v8/types"
)

// startSequentialFramedFake serves an unbounded number of RPCs over a single
// SASL-framed connection, which is how the metastore actually behaves: the
// poller holds one connection and calls get_next_notification on a loop.
//
// The single-shot fake in sasl_test.go cannot catch a fault that only appears
// from the second call onward — a byte left unconsumed in one reply
// desynchronises every later one — so this fake keeps serving until the client
// hangs up.
func startSequentialFramedFake(t *testing.T, served *int) string {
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
		if _, _, err := readSaslMessage(conn); err != nil {
			return
		}
		if err := writeSaslMessage(conn, saslStatusComplete, nil); err != nil {
			return
		}

		for {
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
			switch method {
			case "get_current_notificationEventId":
				w.writeFieldBegin(typeStruct, 0)
				w.writeFieldBegin(typeI64, 1)
				w.writeI64(777)
				w.writeFieldStop() // end CurrentNotificationEventId
				w.writeFieldStop() // end result
			default:
				// Alternate empty and single-event batches: an idle metastore
				// returns an empty list, and that is the shortest reply there
				// is — the likeliest to leave a trailing byte behind.
				w.writeFieldBegin(typeStruct, 0)
				w.writeFieldBegin(typeList, 1)
				w.writeByte(typeStruct)
				if *served%2 == 0 {
					w.writeI32(0)
				} else {
					w.writeI32(1)
					w.writeFieldBegin(typeI64, 1)
					w.writeI64(int64(100 + *served))
					w.writeFieldBegin(typeI32, 2)
					w.writeI32(1700000000)
					w.writeFieldBegin(typeString, 3)
					w.writeString("CREATE_DATABASE")
					w.writeFieldBegin(typeString, 4)
					w.writeString("sales")
					w.writeFieldStop() // end event
				}
				w.writeFieldStop() // end NotificationEventResponse
				w.writeFieldStop() // end result
			}
			*served++

			response := make([]byte, 4+len(w.buf))
			binary.BigEndian.PutUint32(response, uint32(len(w.buf)))
			copy(response[4:], w.buf)
			if _, err := conn.Write(response); err != nil {
				return
			}
		}
	}()
	return listener.Addr().String()
}

// TestSequentialCallsOverSASLTransport is the regression guard for the poll
// loop: many RPCs on one framed connection must all decode. A reply parsed one
// byte short does not fail where it happens — the leftover is read as the next
// reply's header — so the symptom is a timeout on a later call, and a
// single-call test stays green throughout.
func TestSequentialCallsOverSASLTransport(t *testing.T) {
	served := 0
	client := NewClient(startSequentialFramedFake(t, &served), 5*time.Second)
	client.conn = nil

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

	if _, err := client.CurrentNotificationEventID(context.Background()); err != nil {
		t.Fatalf("positioning call: %v", err)
	}
	for i := 0; i < 12; i++ {
		if _, err := client.GetNextNotifications(context.Background(), int64(i), 500); err != nil {
			t.Fatalf("poll %d of 12 on the same connection: %v", i+1, err)
		}
	}
}

// A declared exception is a normal reply, not a broken stream, so the decoder
// must leave the connection positioned immediately after it.
//
// Every caller happens to drop the connection on error today, which would mask
// a decoder that stopped mid-struct — so this drives readResult directly over a
// buffer holding two back-to-back results and checks where the reader lands.
// That is the property; the callers' drop is just a habit that hides its
// absence.
func TestDeclaredExceptionLeavesTheStreamPositioned(t *testing.T) {
	// Result 1: a declared exception at field 1, then ANOTHER field before
	// STOP. A decoder that returns at the exception leaves those bytes behind.
	first := &writer{}
	first.writeFieldBegin(typeStruct, 1)
	first.writeFieldBegin(typeString, 1)
	first.writeString("MetaException(message=transient)")
	first.writeFieldStop() // end exception struct
	first.writeFieldBegin(typeI32, 2)
	first.writeI32(4242)
	first.writeFieldStop() // end result

	// Result 2: an ordinary empty batch, which must decode cleanly afterwards.
	second := &writer{}
	second.writeFieldBegin(typeStruct, 0)
	second.writeFieldBegin(typeList, 1)
	second.writeByte(typeStruct)
	second.writeI32(0)
	second.writeFieldStop() // end NotificationEventResponse
	second.writeFieldStop() // end result

	stream := append(append([]byte{}, first.buf...), second.buf...)
	r := &reader{src: bytes.NewReader(stream)}
	client := NewClient("unused", time.Second)

	err := client.readResult(r, func(*reader, byte) error { return nil })
	if err == nil {
		t.Fatal("expected the declared MetaException to surface")
	}
	if !strings.Contains(err.Error(), "transient") {
		t.Fatalf("error should carry the metastore message, got: %v", err)
	}

	// The reader must now sit exactly at the start of the second result. If it
	// does not, this decodes garbage or fails outright — which is precisely the
	// shape of the bug that shipped.
	reached := false
	if err := client.readResult(r, func(res *reader, _ byte) error {
		reached = true
		return drainStruct(res)
	}); err != nil {
		t.Fatalf("second result did not decode — the stream was left mid-struct: %v", err)
	}
	if !reached {
		t.Fatal("second result decoded without its success field")
	}
}

// After the acceptor proof (AP_REP) the client MUST send an OK carrying a
// zero-length payload, per RFC 2222 §7.2.1 — even though the mechanism has no
// further token to emit, because the Kerberos context is established the moment
// the proof verifies.
//
// The server blocks on that message before proposing the security layer, so
// omitting it deadlocks both ends: the client waits for COMPLETE that the
// server will not send until it hears from the client. That is the deadlock
// this guards, and it is invisible to a test that only checks the happy path
// where the server speaks first.
func TestClientAnswersAcceptorProofWithEmptyOK(t *testing.T) {
	type observed struct {
		status byte
		length int
	}
	answers := make(chan observed, 1)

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
		// START names the mechanism; the AP_REQ follows as its own message.
		if status, _, err := readSaslMessage(conn); err != nil || status != saslStatusStart {
			return
		}
		if _, _, err := readSaslMessage(conn); err != nil {
			return
		}
		// An acceptor proof: an ASN.1 Kerberos tag, deliberately NOT the
		// "05 04" wrap-token header that selects the security-layer branch.
		if err := writeSaslMessage(conn, saslStatusOK, []byte{0x6f, 0x20, 0x30, 0x1e}); err != nil {
			return
		}
		// Whatever the client sends back is the thing under test. Bounded, so a
		// client that sends nothing fails the assertion instead of hanging.
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		status, payload, err := readSaslMessage(conn)
		if err != nil {
			answers <- observed{status: 0, length: -1}
			return
		}
		answers <- observed{status: status, length: len(payload)}
		_ = writeSaslMessage(conn, saslStatusComplete, nil)
	}()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()
	framed, err := saslGSSAPIHandshake(conn, "GSSAPI", mockInitToken([]byte{0x01}))
	if err != nil {
		t.Fatalf("handshake did not complete: %v", err)
	}
	defer framed.Close()

	select {
	case got := <-answers:
		if got.length == -1 {
			t.Fatal("client sent nothing after the acceptor proof — the server " +
				"blocks there, which is the deadlock this guards")
		}
		if got.status != saslStatusOK {
			t.Fatalf("client answered status %d, want OK (%d)", got.status, saslStatusOK)
		}
		if got.length != 0 {
			t.Fatalf("client answered OK with a %d-byte payload, want zero-length",
				got.length)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("server never saw a reply to the acceptor proof")
	}
}

// A metastore configured with hadoop.rpc.protection=privacy (or integrity)
// offers only that layer. Selecting "none" anyway is what makes Java answer
// "No common protection layer between client and server" — a message that says
// nothing about which side is misconfigured or what to change.
//
// The client must instead report what the server requires and name the setting
// an operator controls.
func TestUnsupportedProtectionLevelIsNamed(t *testing.T) {
	cases := []struct {
		name    string
		offered byte
		want    string
	}{
		{"privacy only", layerConf, "privacy"},
		{"integrity only", layerIntegrity, "integrity"},
		{"integrity or privacy", layerIntegrity | layerConf, "integrity or privacy"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := describeLayers(tc.offered); got != tc.want {
				t.Fatalf("describeLayers(0x%02x) = %q, want %q", tc.offered, got, tc.want)
			}
		})
	}

	// A server that does offer "none" must still be accepted.
	if got := describeLayers(layerNone | layerIntegrity); got != "authentication or integrity" {
		t.Fatalf("describeLayers = %q", got)
	}
}

// RFC 4121 §4.2.4 sealed wrap tokens.
//
// gokrb5 builds only the unsealed layout, so this is hand-rolled and therefore
// the part most likely to be subtly wrong. These check the shape a Java peer
// actually parses, not just that a round trip happens to work.
func TestSealedWrapTokenShape(t *testing.T) {
	key := testSessionKey(t)
	payload := []byte("get_next_notification arguments")

	token, err := sealWrapToken(key, 7, payload)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	if len(token) < gssHeaderLen {
		t.Fatalf("token is %d bytes", len(token))
	}
	if token[0] != 0x05 || token[1] != 0x04 {
		t.Fatalf("token id = %02x %02x, want 05 04", token[0], token[1])
	}
	// The Sealed flag is the whole point: without it a peer treats the
	// ciphertext as plaintext and the checksum never matches.
	if token[2]&gssFlagSealed == 0 {
		t.Fatalf("Sealed flag not set (flags %02x)", token[2])
	}
	// SentByAcceptor must be clear on an initiator token.
	if token[2]&0x01 != 0 {
		t.Fatalf("SentByAcceptor set on an initiator token (flags %02x)", token[2])
	}
	if token[3] != gssFillerByte {
		t.Fatalf("filler = %02x, want FF", token[3])
	}
	if seq := binary.BigEndian.Uint64(token[8:16]); seq != 7 {
		t.Fatalf("sequence number = %d, want 7", seq)
	}
	// The payload must not appear in the clear anywhere in the token.
	if bytes.Contains(token, payload) {
		t.Fatal("plaintext is visible inside a sealed token")
	}
}

// A token this client seals must be one it can open, including the trailing
// header copy that binds the sequence number to the ciphertext.
func TestSealedWrapTokenRoundTrip(t *testing.T) {
	key := testSessionKey(t)
	for _, size := range []int{0, 1, 15, 16, 17, 4096} {
		payload := bytes.Repeat([]byte{'x'}, size)
		token, err := sealWrapToken(key, 3, payload)
		if err != nil {
			t.Fatalf("seal %d bytes: %v", size, err)
		}
		// Opening uses the acceptor key usage, so re-seal under the acceptor's
		// usage to model the reply direction.
		got, err := openWrapTokenWithUsage(key, token, keyusage.GSSAPI_INITIATOR_SEAL)
		if err != nil {
			t.Fatalf("open %d bytes: %v", size, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("round trip of %d bytes returned %d", size, len(got))
		}
	}
}

// A peer that rotates its token must still be readable: MIT and Java do not
// both choose RRC=0, and ignoring the rotation decrypts garbage.
func TestSealedWrapTokenHonoursRotation(t *testing.T) {
	key := testSessionKey(t)
	payload := []byte("rotated payload")
	token, err := sealWrapToken(key, 1, payload)
	if err != nil {
		t.Fatal(err)
	}

	// Re-stamp RRC and rotate the data right by that much, as a sender would.
	const rrc = 5
	rotated := append([]byte(nil), token...)
	binary.BigEndian.PutUint16(rotated[6:8], rrc)
	data := append([]byte(nil), token[gssHeaderLen:]...)
	n := rrc % len(data)
	right := make([]byte, len(data))
	copy(right, data[len(data)-n:])
	copy(right[n:], data[:len(data)-n])
	copy(rotated[gssHeaderLen:], right)

	got, err := openWrapTokenWithUsage(key, rotated, keyusage.GSSAPI_INITIATOR_SEAL)
	if err != nil {
		t.Fatalf("a rotated token must still open: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("rotation not undone: got %q", got)
	}
}

func testSessionKey(t *testing.T) krbtypes.EncryptionKey {
	t.Helper()
	return krbtypes.EncryptionKey{
		KeyType:  etypeID.AES256_CTS_HMAC_SHA1_96,
		KeyValue: bytes.Repeat([]byte{0x5A}, 32),
	}
}
