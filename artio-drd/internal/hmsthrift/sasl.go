package hmsthrift

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
	"time"

	krbclient "github.com/jcmturner/gokrb5/v8/client"
	"github.com/jcmturner/gokrb5/v8/crypto"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/spnego"
	krbtypes "github.com/jcmturner/gokrb5/v8/types"
)

// SASL support for kerberized metastores.
//
// Hive fronts the Thrift service with TSaslTransport: during negotiation each
// message is [1 status byte][4 payload length][payload]; afterwards messages
// use a bare unsigned 4-byte length frame. GSSAPI exchanges Kerberos
// AP_REQ/AP_REP tokens produced by gokrb5.

const (
	saslStatusStart    byte = 1
	saslStatusOK       byte = 2
	saslStatusBad      byte = 3
	saslStatusError    byte = 4
	saslStatusComplete byte = 5
	maxSASLPayload          = 1 << 24 // a negotiation payload is never large
	maxSASLFrame            = 1 << 30 // but a notification batch can be
	maxSASLRounds           = 10      // GSSAPI needs at most three; bound anyway
	// frameGrowHint is how much of a claimed frame is reserved before the
	// bytes arrive. Large enough that an ordinary batch does not re-grow
	// repeatedly, small enough that a hostile header buys nothing.
	frameGrowHint = 1 << 20
)

// NewKerberosClient returns a client that authenticates to the metastore with
// GSSAPI before speaking Thrift. The SPN must match the metastore's service
// principal (typically "hive/_HOST@REALM"; _HOST resolves against the endpoint).
func NewKerberosClient(endpoint string, timeout time.Duration, kerberos *krbclient.Client, spn string) (*Client, error) {
	if kerberos == nil {
		return nil, errors.New("hmsthrift: a Kerberos client is required")
	}
	if strings.TrimSpace(spn) == "" {
		return nil, errors.New("hmsthrift: a metastore service principal is required")
	}
	client := NewClient(endpoint, timeout)
	client.kerberos = kerberos
	client.spn = spn
	return client, nil
}

// saslGSSAPIHandshake runs the TSaslTransport negotiation and returns the
// connection wrapped so subsequent reads/writes are framed. initToken is a
// parameter so tests can drive the state machine without a KDC.
func saslGSSAPIHandshake(conn net.Conn, mechanism string, initToken func() ([]byte, krbtypes.EncryptionKey, error)) (net.Conn, error) {
	// The negotiation has no request/response structure for the deadline
	// logic in call() to piggyback on, so bound it here: without this a
	// server that stops answering mid-handshake hangs the caller forever.
	if err := conn.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return nil, fmt.Errorf("hmsthrift: SASL deadline: %w", err)
	}
	defer func() { _ = conn.SetDeadline(time.Time{}) }() // call() re-arms per request

	debug := os.Getenv("ARTIO_SASL_DEBUG") != ""
	step := func(format string, args ...any) {
		if debug {
			fmt.Fprintf(os.Stderr, "artio-sasl: "+format+"\n", args...)
		}
	}

	if err := writeSaslMessage(conn, saslStatusStart, []byte(mechanism)); err != nil {
		return nil, fmt.Errorf("hmsthrift: SASL start: %w", err)
	}
	step("sent START mechanism=%s", mechanism)

	// GSSAPI is client-speaks-first: send the AP_REQ immediately. Hive's
	// metastore transport never challenges, so waiting deadlocks both ends.
	token, key, err := initToken()
	if err != nil {
		return nil, fmt.Errorf("hmsthrift: SASL ticket: %w", err)
	}
	sessionKey := &key
	// RFC 4121 §4.2.6: each direction numbers its tokens from its own initial
	// value. Ours is the one our authenticator carried; the metastore's is
	// learned from the first token it wraps, its security-layer proposal.
	ownSeq := initiatorSeqNumber(token, key)
	var peerSeq uint64
	if err := writeSaslMessage(conn, saslStatusOK, token); err != nil {
		// A server that refuses the mechanism answers START with BAD and
		// closes without reading the token, so this write can meet the reset
		// that close sends (EPIPE or "connection reset by peer"). The refusal
		// is already on the wire: report it, not the reset, or the operator
		// sees a broken pipe where the server said why. Same fix as
		// thriftsasl 32bab40.
		if status, payload, rerr := readSaslMessage(conn); rerr == nil && (status == saslStatusBad || status == saslStatusError) {
			return nil, fmt.Errorf("hmsthrift: SASL rejected by the server: %s",
				strings.TrimSpace(string(payload)))
		}
		return nil, fmt.Errorf("hmsthrift: SASL init token: %w", err)
	}
	step("sent OK initToken len=%d", len(token))

	layer := layerNone
	for round := 0; round < maxSASLRounds; round++ {
		status, payload, err := readSaslMessage(conn)
		if err != nil {
			return nil, fmt.Errorf("hmsthrift: SASL handshake: %w", err)
		}
		step("recv status=%d payloadLen=%d", status, len(payload))
		switch status {
		case saslStatusBad, saslStatusError:
			return nil, fmt.Errorf("hmsthrift: SASL rejected by the server: %s",
				strings.TrimSpace(string(payload)))
		case saslStatusComplete:
			// Some servers prove their identity with a final wrapped token;
			// others send an empty COMPLETE. Verify when we can, tolerate the
			// rest — the acceptor already authenticated us either way.
			if len(payload) > 0 && sessionKey != nil {
				if err := verifyAcceptorToken(payload, *sessionKey); err != nil {
					return nil, err
				}
			}
			step("handshake complete, layer=%s", describeLayers(layer))
			framed := newSASLFrameConn(conn, layer, sessionKey)
			framed.sendSeq, framed.recvSeq = ownSeq, peerSeq
			return framed, nil
		case saslStatusOK:
			switch {
			case len(payload) == 0:
				// Bare OK = a challenge-first server asking for our token;
				// we have already sent it, so acknowledge and keep reading.
				if err := writeSaslMessage(conn, saslStatusOK, nil); err != nil {
					return nil, fmt.Errorf("hmsthrift: SASL response: %w", err)
				}
				step("sent OK empty (challenge answered)")

			case isWrapToken(payload):
				// Security-layer negotiation: the server wraps its proposed
				// buffer/QOP bits, and the client answers with COMPLETE
				// carrying its own wrapped choice.
				answer, err := negotiateSecurityLayer(*sessionKey, payload, &layer, ownSeq, &peerSeq)
				if err != nil {
					return nil, fmt.Errorf("hmsthrift: SASL security layer: %w", err)
				}
				if err := writeSaslMessage(conn, saslStatusComplete, answer); err != nil {
					return nil, fmt.Errorf("hmsthrift: SASL layer answer: %w", err)
				}
				step("sent COMPLETE wrapped layer choice len=%d", len(answer))

			default:
				// An acceptor proof (AP_REP). RFC 2222 §7.2.1 requires an OK
				// with a zero-length payload even though the mechanism
				// produces no further token. The server blocks on it before
				// proposing the security layer.
				if err := writeSaslMessage(conn, saslStatusOK, nil); err != nil {
					return nil, fmt.Errorf("hmsthrift: SASL response: %w", err)
				}
				step("sent OK empty (post-acceptor, RFC 2222 §7.2.1)")
			}
		default:
			return nil, fmt.Errorf("hmsthrift: unexpected SASL status %d", status)
		}
	}
	return nil, errors.New("hmsthrift: SASL negotiation did not complete")
}

// SASL security layers, RFC 4752 §3.1. These are the values Hadoop's
// hadoop.rpc.protection maps onto: authentication, integrity, privacy.
const (
	layerNone      byte = 0x01 // authentication only
	layerIntegrity byte = 0x02 // auth-int: every message carries a MIC
	layerConf      byte = 0x04 // auth-conf: every message is encrypted
)

// ErrQOPUnsupported reports that the server requires a protection level this
// client cannot speak. Callers can distinguish it from a credential failure,
// which needs a completely different fix.
var ErrQOPUnsupported = errors.New("unsupported SASL protection level")

// describeLayers names a server's offered bitmask in the vocabulary an operator
// sees in hadoop.rpc.protection, rather than as a number.
func describeLayers(mask byte) string {
	var names []string
	if mask&layerNone != 0 {
		names = append(names, "authentication")
	}
	if mask&layerIntegrity != 0 {
		names = append(names, "integrity")
	}
	if mask&layerConf != 0 {
		names = append(names, "privacy")
	}
	if len(names) == 0 {
		return fmt.Sprintf("an unrecognised layer mask 0x%02x", mask)
	}
	return strings.Join(names, " or ")
}

// verifyAcceptorToken checks a server proof wrapped under the session key. A
// token that does not parse as a WrapToken is ignored: acceptors differ in
// whether they send AP_REP raw or wrapped.
func verifyAcceptorToken(payload []byte, sessionKey krbtypes.EncryptionKey) error {
	var token gssapi.WrapToken
	if err := token.Unmarshal(payload, true); err != nil {
		return nil
	}
	if _, err := token.Verify(sessionKey, keyusage.GSSAPI_ACCEPTOR_SEAL); err != nil {
		return fmt.Errorf("hmsthrift: SASL server identity check failed: %w", err)
	}
	return nil
}

func writeSaslMessage(conn net.Conn, status byte, payload []byte) error {
	header := make([]byte, 5)
	header[0] = status
	binary.BigEndian.PutUint32(header[1:], uint32(len(payload))) // #nosec G115 -- a SASL token from the Kerberos library, kilobytes long
	if _, err := conn.Write(header); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func readSaslMessage(conn net.Conn) (byte, []byte, error) {
	var header [5]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return 0, nil, err
	}
	length := binary.BigEndian.Uint32(header[1:])
	if length > maxSASLPayload {
		return header[0], nil, fmt.Errorf("SASL message length %d exceeds %d", length, maxSASLPayload)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return header[0], nil, err
	}
	return header[0], payload, nil
}

// saslFrameConn is the post-handshake transport: every message is prefixed with
// its unsigned big-endian length. It satisfies net.Conn so the existing
// request/response code is unchanged.
type saslFrameConn struct {
	net.Conn
	wbuf   []byte // outgoing message buffer; Flush frames it
	buf    []byte // incoming frame payload
	offset int

	// layer is the negotiated SASL security layer; sessionKey wraps under it.
	layer      byte
	sessionKey krbtypes.EncryptionKey
	// sendSeq and recvSeq are the sequence numbers of the last token sent
	// and the last token accepted. The handshake seeds them from the
	// negotiation tokens, so the first data frame in each direction carries
	// the next number on from there — not 1. A Java metastore starts its own
	// count at the random value in its AP_REP.
	sendSeq uint64
	recvSeq uint64
}

func newSASLFrameConn(conn net.Conn, layer byte, sessionKey *krbtypes.EncryptionKey) *saslFrameConn {
	framed := &saslFrameConn{Conn: conn, layer: layer}
	if sessionKey != nil {
		framed.sessionKey = *sessionKey
	}
	return framed
}

// wrap applies the negotiated security layer to one outgoing frame. Once a
// layer is in force the peer expects a GSSAPI token, not bare Thrift bytes.
func (conn *saslFrameConn) wrap(payload []byte) ([]byte, error) {
	if conn.layer == layerNone {
		return payload, nil
	}
	if conn.layer == layerConf {
		conn.sendSeq++
		return sealWrapToken(conn.sessionKey, conn.sendSeq, payload)
	}

	token, err := gssapi.NewInitiatorWrapToken(payload, conn.sessionKey)
	if err != nil {
		return nil, err
	}
	// gokrb5 stamps sequence zero on every token it builds, and the checksum
	// covers that field, so a peer with sequence detection rejects a stream
	// that repeats it. Count here and re-sign.
	conn.sendSeq++
	token.SndSeqNum = conn.sendSeq
	token.CheckSum = nil
	if err := token.SetCheckSum(conn.sessionKey, keyusage.GSSAPI_INITIATOR_SEAL); err != nil {
		return nil, err
	}
	return token.Marshal()
}

// unwrap reverses wrap for one incoming frame.
func (conn *saslFrameConn) unwrap(frame []byte) ([]byte, error) {
	if conn.layer == layerNone {
		return frame, nil
	}
	if conn.layer == layerConf {
		payload, err := openWrapToken(conn.sessionKey, frame)
		if err != nil {
			return nil, err
		}
		// The sealed token's sequence sits in its header, which openWrapToken
		// does not return; read it there so auth-conf is checked like auth-int.
		if len(frame) >= gssHeaderLen {
			if err := conn.checkRecvSeq(binary.BigEndian.Uint64(frame[8:16])); err != nil {
				return nil, err
			}
		}
		return payload, nil
	}
	var token gssapi.WrapToken
	if err := token.Unmarshal(frame, true); err != nil {
		return nil, fmt.Errorf("hmsthrift: unwrap frame: %w", err)
	}
	if _, err := token.Verify(conn.sessionKey, keyusage.GSSAPI_ACCEPTOR_SEAL); err != nil {
		return nil, fmt.Errorf("hmsthrift: unverifiable frame from the metastore: %w", err)
	}
	if err := conn.checkRecvSeq(token.SndSeqNum); err != nil {
		return nil, err
	}
	return token.Payload, nil
}

// checkRecvSeq enforces that the metastore's frames arrive in order. The
// checksum proves a frame came from the peer, not that it belongs here:
// without this a replayed or reordered frame still verifies.
//
// The count continues from the metastore's security-layer token, whose number
// the handshake recorded. Its starting value is the acceptor's choice (Java
// takes a random one from the AP_REP), so it is learned, never assumed.
func (conn *saslFrameConn) checkRecvSeq(got uint64) error {
	want := conn.recvSeq + 1
	if got != want {
		return fmt.Errorf(
			"hmsthrift: frame carries sequence %d, expected %d — the stream has "+
				"been reordered, replayed or truncated", got, want)
	}
	conn.recvSeq = got
	return nil
}

func (conn *saslFrameConn) Read(p []byte) (int, error) {
	if conn.offset >= len(conn.buf) {
		if debugSASL() {
			fmt.Fprintln(os.Stderr, "artio-sasl: frame read: awaiting frame")
		}
		var header [4]byte
		if _, err := io.ReadFull(conn.Conn, header[:]); err != nil {
			return 0, err
		}
		length := binary.BigEndian.Uint32(header[:])
		if length > maxSASLFrame {
			return 0, fmt.Errorf("hmsthrift: SASL frame length %d exceeds %d", length, maxSASLFrame)
		}
		// The length is the peer's claim, and the cap above is generous
		// because a notification batch can be large. Allocating it up front
		// would let a four-byte header cost a gigabyte before a single body
		// byte arrives, so the buffer grows with what actually turns up: a
		// lying header now costs one chunk and then fails on the read.
		var body bytes.Buffer
		body.Grow(int(min(uint32(frameGrowHint), length)))
		if _, err := io.CopyN(&body, conn.Conn, int64(length)); err != nil {
			conn.buf = nil
			return 0, err
		}
		conn.buf = body.Bytes()
		conn.offset = 0
		plain, err := conn.unwrap(conn.buf)
		if err != nil {
			conn.buf = nil
			return 0, err
		}
		conn.buf = plain
		if len(conn.buf) == 0 {
			return 0, io.EOF
		}
		if debugSASL() {
			fmt.Fprintf(os.Stderr, "artio-sasl: frame read %d bytes head=% x\n",
				len(conn.buf), conn.buf[:min(len(conn.buf), 8)])
		}
	}
	n := copy(p, conn.buf[conn.offset:])
	conn.offset += n
	return n, nil
}

// Write buffers payload bytes; Flush emits them as exactly one frame. Write
// freely and Flush once per message, as TBufferedTransport does.
func (conn *saslFrameConn) Write(p []byte) (int, error) {
	conn.wbuf = append(conn.wbuf, p...)
	return len(p), nil
}

// Flush emits all buffered bytes as exactly one length-prefixed frame.
func (conn *saslFrameConn) Flush() error {
	if len(conn.wbuf) == 0 {
		return nil
	}
	if debugSASL() {
		fmt.Fprintf(os.Stderr, "artio-sasl: frame flush %d bytes\n", len(conn.wbuf))
	}
	if len(conn.wbuf) > maxSASLFrame {
		return fmt.Errorf("hmsthrift: SASL frame of %d bytes exceeds %d", len(conn.wbuf), maxSASLFrame)
	}
	body, err := conn.wrap(conn.wbuf)
	if err != nil {
		return err
	}
	frame := make([]byte, 4+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body))) // #nosec G115 -- a wrapped Thrift frame the daemon built, bounded by its write buffer
	copy(frame[4:], body)
	if _, err := conn.Conn.Write(frame); err != nil {
		return err
	}
	conn.wbuf = conn.wbuf[:0]
	return nil
}

// kerberosInitToken builds the real AP_REQ token from the logged-in client,
// resolving _HOST in the SPN against the connection's host.
func kerberosInitToken(kerberos *krbclient.Client, spnTemplate, host string) func() ([]byte, krbtypes.EncryptionKey, error) {
	return func() ([]byte, krbtypes.EncryptionKey, error) {
		spn := stripRealm(replaceSPNHost(spnTemplate, host))
		ticket, key, err := kerberos.GetServiceTicket(spn)
		if err != nil {
			return nil, krbtypes.EncryptionKey{}, fmt.Errorf("service ticket for %s: %w", spn, err)
		}
		token, err := spnego.NewNegTokenInitKRB5(kerberos, ticket, key)
		if err != nil {
			return nil, krbtypes.EncryptionKey{}, err
		}
		return token.MechTokenBytes, key, nil
	}
}

// stripRealm removes a trailing @REALM. GetServiceTicket applies the client's
// own realm, so a pre-realm'd name yields principal@REALM@REALM.
func stripRealm(spn string) string {
	if idx := strings.LastIndex(spn, "@"); idx > 0 {
		return spn[:idx]
	}
	return spn
}

// replaceSPNHost substitutes _HOST in a principal template with the given host.
func replaceSPNHost(spn, host string) string {
	idx := strings.Index(spn, "_HOST")
	if idx < 0 {
		return spn
	}
	return spn[:idx] + strings.ToLower(host) + spn[idx+len("_HOST"):]
}

func debugSASL() bool { return os.Getenv("ARTIO_SASL_DEBUG") != "" }

// isWrapToken reports whether a negotiation payload carries the RFC 4121 wrap
// token header ("05 04") rather than an ASN.1 Kerberos application tag.
func isWrapToken(payload []byte) bool {
	return len(payload) >= 2 && payload[0] == 0x05 && payload[1] == 0x04
}

// initiatorSeqNumber reads the initial sequence number our AP_REQ's
// authenticator announced, which RFC 4121 makes the number on our first wrap
// token. gokrb5 picks it at random and does not hand it back, so it is read
// out of the token we built. A token that is not a Kerberos AP_REQ (tests
// drive the handshake with stand-ins) leaves zero, the RFC's default when the
// authenticator carries none.
func initiatorSeqNumber(token []byte, sessionKey krbtypes.EncryptionKey) uint64 {
	var krb5 spnego.KRB5Token
	if err := krb5.Unmarshal(token); err != nil || !krb5.IsAPReq() {
		return 0
	}
	if len(krb5.APReq.Ticket.SName.NameString) == 0 {
		return 0
	}
	if err := krb5.APReq.DecryptAuthenticator(sessionKey); err != nil {
		return 0
	}
	return uint64(krb5.APReq.Authenticator.SeqNumber) // #nosec G115 -- the Kerberos sequence number is a 32-bit field carried in an int64; reinterpreted, not narrowed
}

// negotiateSecurityLayer answers the server's wrapped QOP proposal: the server
// proposes its maximum buffer and supported layers, the client replies with
// its own maximum and one chosen layer. ownSeq numbers the answer, our first
// wrap token; peerSeq receives the number on the server's proposal, its first.
func negotiateSecurityLayer(sessionKey krbtypes.EncryptionKey, challenge []byte, chosenLayer *byte, ownSeq uint64, peerSeq *uint64) ([]byte, error) {
	var serverToken gssapi.WrapToken
	if err := serverToken.Unmarshal(challenge, true); err != nil {
		return nil, fmt.Errorf("server layer token: %w", err)
	}
	if _, err := serverToken.Verify(sessionKey, keyusage.GSSAPI_ACCEPTOR_SEAL); err != nil {
		return nil, fmt.Errorf("server layer token verify: %w", err)
	}

	// RFC 4752 §3.1: byte 0 of the server's token is a bitmask of the security
	// layers it will accept; bytes 1-3 are its maximum receive buffer. The
	// client must select exactly one layer the server actually offered.
	if len(serverToken.Payload) < 4 {
		return nil, fmt.Errorf("server layer token is %d bytes, want 4",
			len(serverToken.Payload))
	}
	offered := serverToken.Payload[0]

	// Select the strongest layer both sides can speak. Selecting one the server
	// did not offer is what produces Java's "No common protection layer between
	// client and server"; refusing to offer one the operator requires is what
	// keeps this client off every cluster that sets hadoop.rpc.protection.
	choice := make([]byte, 4)
	copy(choice, serverToken.Payload) // preserve the server's max-buffer hint
	switch {
	case offered&layerConf != 0:
		choice[0] = layerConf
	case offered&layerIntegrity != 0:
		choice[0] = layerIntegrity
	case offered&layerNone != 0:
		choice[0] = layerNone
	default:
		return nil, fmt.Errorf(
			"hmsthrift: metastore offers SASL protection %s, which this client "+
				"cannot speak: %w", describeLayers(offered), ErrQOPUnsupported)
	}
	*chosenLayer = choice[0]
	token, err := gssapi.NewInitiatorWrapToken(choice, sessionKey)
	if err != nil {
		return nil, err
	}
	// gokrb5 stamps sequence zero, but the checksum covers the sequence field
	// and each direction keeps its own counter, starting where that side's
	// AP message said. Ours is ownSeq; the server's is on its proposal.
	if peerSeq != nil {
		*peerSeq = serverToken.SndSeqNum
	}
	token.SndSeqNum = ownSeq
	token.CheckSum = nil
	if err := token.SetCheckSum(sessionKey, keyusage.GSSAPI_INITIATOR_SEAL); err != nil {
		return nil, err
	}
	return token.Marshal()
}

// ── RFC 4121 §4.2.4 wrap tokens with confidentiality ──────────────────────
//
// gokrb5 builds only the UNSEALED layout — header(16) || plaintext ||
// checksum — and never sets the Sealed flag. A sealed token is a different
// shape: the 16-octet header is appended to the plaintext, the whole thing is
// encrypted, and the result is rotated right by (RRC + EC). Encrypting a
// payload and posting it into an unsealed token, which is what the surrounding
// ecosystem tends to do, produces something no Java peer will accept.
//
// EC and RRC are emitted as zero — no filler, no rotation, which the spec
// permits — but a received token is un-rotated by whatever the peer chose,
// since MIT and Java do not both pick zero.

const (
	gssTokenIDWrap0 = 0x05
	gssTokenIDWrap1 = 0x04
	gssFlagSealed   = 0x02
	gssFillerByte   = 0xFF
	gssHeaderLen    = 16
)

// sealWrapToken encrypts payload into an initiator-side sealed wrap token.
func sealWrapToken(key krbtypes.EncryptionKey, seq uint64, payload []byte) ([]byte, error) {
	encType, err := crypto.GetEtype(key.KeyType)
	if err != nil {
		return nil, err
	}

	// EC counts filler octets inserted between the payload and the trailing
	// header, and it exists because not every cipher preserves length. A block
	// cipher in CBC mode — 3DES, for one — pads its input, so decrypting
	// returns more bytes than were encrypted and a receiver that assumes
	// otherwise hands back the padding as payload. Pad deliberately, to the
	// cipher's block size, and declare it. AES-CTS reports a block size of one
	// and needs no filler, which is why this stayed invisible against AES.
	extraCount := 0
	if block := encType.GetMessageBlockByteSize(); block > 1 {
		if remainder := (len(payload) + gssHeaderLen) % block; remainder != 0 {
			extraCount = block - remainder
		}
	}

	header := make([]byte, gssHeaderLen)
	header[0], header[1] = gssTokenIDWrap0, gssTokenIDWrap1
	header[2] = gssFlagSealed // initiator: SentByAcceptor stays clear
	header[3] = gssFillerByte
	binary.BigEndian.PutUint16(header[4:6], uint16(extraCount))
	binary.BigEndian.PutUint16(header[6:8], 0)
	binary.BigEndian.PutUint64(header[8:16], seq)

	plain := make([]byte, 0, len(payload)+extraCount+gssHeaderLen)
	plain = append(plain, payload...)
	plain = append(plain, make([]byte, extraCount)...)
	plain = append(plain, header...)

	_, ciphertext, err := encType.EncryptMessage(key.KeyValue, plain,
		keyusage.GSSAPI_INITIATOR_SEAL)
	if err != nil {
		return nil, err
	}

	// RFC 4121 §4.2.6.2: the sender rotates the encrypted data right by
	// (RRC + EC) and the receiver rotates left by the same. Implementing only
	// the receive half cancels out whenever EC is zero — every AES etype — so
	// the omission hides until a padding cipher puts filler in.
	if extraCount > 0 {
		ciphertext = rotateRightBytes(ciphertext, extraCount)
	}
	return append(header, ciphertext...), nil
}

// rotateRightBytes applies the sender-side rotation.
func rotateRightBytes(b []byte, n int) []byte {
	if len(b) == 0 {
		return b
	}
	n %= len(b)
	if n == 0 {
		return b
	}
	out := make([]byte, len(b))
	copy(out, b[len(b)-n:])
	copy(out[n:], b[:len(b)-n])
	return out
}

// openWrapToken reverses sealWrapToken for an acceptor-side token.
func openWrapToken(key krbtypes.EncryptionKey, token []byte) ([]byte, error) {
	return openWrapTokenWithUsage(key, token, keyusage.GSSAPI_ACCEPTOR_SEAL)
}

// openWrapTokenWithUsage is openWrapToken with the key usage supplied, so a
// token this side sealed can be opened in a test without a live peer.
func openWrapTokenWithUsage(key krbtypes.EncryptionKey, token []byte, usage uint32) ([]byte, error) {
	if len(token) < gssHeaderLen {
		return nil, fmt.Errorf("hmsthrift: wrap token is %d bytes, want at least %d",
			len(token), gssHeaderLen)
	}
	if token[0] != gssTokenIDWrap0 || token[1] != gssTokenIDWrap1 {
		return nil, fmt.Errorf("hmsthrift: not a wrap token (id %02x %02x)", token[0], token[1])
	}
	if token[2]&gssFlagSealed == 0 {
		return nil, errors.New("hmsthrift: expected a sealed wrap token under auth-conf")
	}
	extraCount := int(binary.BigEndian.Uint16(token[4:6]))
	rotation := int(binary.BigEndian.Uint16(token[6:8]))

	data := append([]byte(nil), token[gssHeaderLen:]...)
	if len(data) > 0 && (rotation+extraCount) > 0 {
		data = rotateLeftBytes(data, rotation+extraCount)
	}

	plain, err := crypto.DecryptMessage(data, key, usage)
	if err != nil {
		return nil, fmt.Errorf("hmsthrift: decrypt wrap token: %w", err)
	}
	// Trailing filler and the copy of the header are not payload.
	trailer := gssHeaderLen + extraCount
	if len(plain) < trailer {
		return nil, fmt.Errorf("hmsthrift: sealed token holds %d bytes, less than its %d-byte trailer",
			len(plain), trailer)
	}
	return plain[:len(plain)-trailer], nil
}

// rotateLeftBytes undoes the sender's right rotation.
func rotateLeftBytes(b []byte, n int) []byte {
	n %= len(b)
	if n == 0 {
		return b
	}
	out := make([]byte, len(b))
	copy(out, b[n:])
	copy(out[len(b)-n:], b[:n])
	return out
}
