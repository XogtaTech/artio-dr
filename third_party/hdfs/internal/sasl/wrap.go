package sasl

// RFC 2831 integrity/privacy (wrap) support for SASL DIGEST-MD5 connections.
// The Hadoop RPC framework carries these wrapped blobs inside RpcSaslProto
// WRAP messages (for the kerberos transport, see internal/rpc/sasl_transport).

import (
	"bytes"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rc4"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math"
)

const (
	macHMACLen     = 10
	macMsgTypeLen  = 2
	macSeqNumLen   = 4
	wrapOverhead   = macHMACLen + macMsgTypeLen + macSeqNumLen
)

// macMsgType is the RFC 2831 message type constant (version 0x0100).
var macMsgType = []byte{0x00, 0x01}

// RFC2831Wrap seals and unseals messages for a DIGEST-MD5 connection that
// negotiated integrity (auth-int) or privacy (auth-conf) protection.
type RFC2831Wrap struct {
	qop string

	sendMAC hash.Hash
	recvMAC hash.Hash

	encryptor *rc4.Cipher
	decryptor *rc4.Cipher

	sendSeqNum uint32
	readSeqNum uint32
}

// NewRFC2831Wrap derives the signing/sealing keys from the RFC 2831 A1 value
// for the given negotiated qop ("auth-int" or "auth-conf"). The cipher is the
// one selected during the handshake; it is ignored for auth-int.
func NewRFC2831Wrap(a1 string, qop string, cipher string) (*RFC2831Wrap, error) {
	if qop != QopIntegrity && qop != QopPrivacy {
		return nil, errors.New("cannot wrap: negotiated qop does not protect data")
	}

	kic, kis := integrityKeys(a1)
	w := &RFC2831Wrap{
		qop:     qop,
		sendMAC: hmac.New(md5.New, kic),
		recvMAC: hmac.New(md5.New, kis),
	}

	if qop == QopPrivacy {
		kcc, kcs, err := privacyKeys(a1, cipher)
		if err != nil {
			return nil, err
		}
		encryptor, err := rc4.NewCipher(kcc)
		if err != nil {
			return nil, err
		}

		decryptor, err := rc4.NewCipher(kcs)
		if err != nil {
			return nil, err
		}

		w.encryptor = encryptor
		w.decryptor = decryptor
	}

	return w, nil
}

// Wrap produces a single RFC 2831 wrapped message: [msg|hmac|msgType|seqnum],
// with [msg|hmac] encrypted first if privacy was negotiated.
func (w *RFC2831Wrap) Wrap(msg []byte) []byte {
	if len(msg) > math.MaxInt-wrapOverhead {
		panic("sasl: message too large to wrap")
	}
	seq := seqNumBytes(w.sendSeqNum)
	out := make([]byte, 0, len(msg)+wrapOverhead)

	// The HMAC is computed over the plaintext message.
	w.sendMAC.Reset()
	w.sendMAC.Write(seq[:])
	w.sendMAC.Write(msg)
	var sum [md5.Size]byte
	macBytes := w.sendMAC.Sum(sum[:0])[:macHMACLen]

	out = append(out, msg...)
	out = append(out, macBytes...)

	if w.qop == QopPrivacy {
		w.encryptor.XORKeyStream(out, out)
	}

	out = append(out, macMsgType...)
	out = append(out, seq[:]...)
	w.sendSeqNum++

	return out
}

// Unwrap verifies and decodes a single RFC 2831 wrapped message. The input
// must be exactly one wrapped message.
func (w *RFC2831Wrap) Unwrap(input []byte) ([]byte, error) {
	if len(input) < macMsgTypeLen+macSeqNumLen+macHMACLen {
		return nil, errors.New("digest-md5 wrapped message is too short")
	}

	seqNumStart := len(input) - macSeqNumLen
	msgTypeStart := seqNumStart - macMsgTypeLen

	if !bytes.Equal(macMsgType, input[msgTypeStart:seqNumStart]) {
		return nil, errors.New("digest-md5 wrapped message has an invalid message type")
	}

	seq := seqNumBytes(w.readSeqNum)
	if !bytes.Equal(seq[:], input[seqNumStart:]) {
		return nil, errors.New("digest-md5 wrapped message has an invalid sequence number")
	}

	payload := make([]byte, len(input)-macMsgTypeLen-macSeqNumLen)
	copy(payload, input[:len(payload)])

	if w.qop == QopPrivacy {
		w.decryptor.XORKeyStream(payload, payload)
	}

	dataLen := len(payload) - macHMACLen
	msg := payload[:dataLen]
	wireMAC := payload[dataLen:]

	w.recvMAC.Reset()
	w.recvMAC.Write(seq[:])
	w.recvMAC.Write(msg)
	var sum [md5.Size]byte
	expectedMAC := w.recvMAC.Sum(sum[:0])[:macHMACLen]

	if !hmac.Equal(expectedMAC, wireMAC) {
		return nil, errors.New("digest-md5 wrapped message failed the integrity check")
	}

	w.readSeqNum++
	return msg, nil
}

func seqNumBytes(seqnum uint32) [4]byte {
	var out [4]byte
	binary.BigEndian.PutUint32(out[:], seqnum)
	return out
}

// integrityKeys derives the digest-md5 integrity keys from A1.
func integrityKeys(a1 string) ([]byte, []byte) {
	clientIntMagicStr := []byte("Digest session key to client-to-server signing key magic constant")
	serverIntMagicStr := []byte("Digest session key to server-to-client signing key magic constant")

	sum := h(a1)
	kic := md5.Sum(append(sum[:], clientIntMagicStr...))
	kis := md5.Sum(append(sum[:], serverIntMagicStr...))

	return kic[:], kis[:]
}

// privacyKeys derives the digest-md5 privacy (sealing) keys from A1.
func privacyKeys(a1 string, cipher string) ([]byte, []byte, error) {
	sum := h(a1)
	var n int
	switch cipher {
	case "rc4-40":
		n = 5
	case "rc4-56":
		n = 7
	case "rc4":
		n = md5.Size
	default:
		return nil, nil, fmt.Errorf("unsupported digest-md5 cipher: %q", cipher)
	}

	kcc := md5.Sum(append(sum[:n],
		[]byte("Digest H(A1) to client-to-server sealing key magic constant")...))
	kcs := md5.Sum(append(sum[:n],
		[]byte("Digest H(A1) to server-to-client sealing key magic constant")...))

	return kcc[:], kcs[:], nil
}
