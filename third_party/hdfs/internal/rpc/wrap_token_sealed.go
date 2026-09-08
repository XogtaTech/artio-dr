package rpc

// RFC 4121 §4.2.4 wrap tokens with confidentiality, for hadoop.rpc.protection
// set to privacy (auth-conf).
//
// gokrb5 builds only the UNSEALED layout — header(16) || plaintext ||
// checksum — and never sets the Sealed flag, so there is nothing upstream to
// call. Encrypting a payload and posting it into an unsealed token, which is
// what this package did on the read side, produces a shape no Java peer emits
// or accepts.
//
// A sealed token appends the 16-octet header to the plaintext, encrypts the
// whole thing, and rotates the result right by (RRC + EC). See VENDORING.md.

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/jcmturner/gokrb5/v8/crypto"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	krbtypes "github.com/jcmturner/gokrb5/v8/types"
)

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
		return nil, fmt.Errorf("wrap token is %d bytes, want at least %d",
			len(token), gssHeaderLen)
	}
	if token[0] != gssTokenIDWrap0 || token[1] != gssTokenIDWrap1 {
		return nil, fmt.Errorf("not a wrap token (id %02x %02x)", token[0], token[1])
	}
	if token[2]&gssFlagSealed == 0 {
		return nil, errors.New("expected a sealed wrap token under auth-conf")
	}
	extraCount := int(binary.BigEndian.Uint16(token[4:6]))
	rotation := int(binary.BigEndian.Uint16(token[6:8]))

	data := append([]byte(nil), token[gssHeaderLen:]...)
	if len(data) > 0 && (rotation+extraCount) > 0 {
		data = rotateLeftBytes(data, rotation+extraCount)
	}

	plain, err := crypto.DecryptMessage(data, key, usage)
	if err != nil {
		return nil, fmt.Errorf("decrypt wrap token: %w", err)
	}
	// The trailing filler and header copy are not payload.
	trailer := gssHeaderLen + extraCount
	if len(plain) < trailer {
		return nil, fmt.Errorf("sealed token holds %d bytes, less than its %d-byte trailer",
			len(plain), trailer)
	}
	return plain[:len(plain)-trailer], nil
}

// rotateLeftBytes undoes the sender's right rotation. MIT and Java do not both
// choose RRC=0, so ignoring it decrypts garbage.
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
