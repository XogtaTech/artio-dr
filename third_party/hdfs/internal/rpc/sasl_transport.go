package rpc

import (
	"fmt"
	"io"

	hadoop "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_common"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	krbtypes "github.com/jcmturner/gokrb5/v8/types"
	"google.golang.org/protobuf/proto"
)

// saslTransport implements encrypted or signed RPC.
type saslTransport struct {
	basicTransport

	// sessionKey is the encryption key used to decrypt and encrypt the payload.
	sessionKey krbtypes.EncryptionKey
	// privacy indicates full message encryption
	privacy bool

	// seqNum counts messages this side has sent. GSSAPI wrap tokens carry a
	// sequence number covered by the checksum, and a peer with sequence
	// detection enabled rejects a stream that repeats one. gokrb5 stamps zero
	// on every token it builds, so the counter has to live here.
	seqNum uint64
}

// writeRequest wraps an RPC request in the SASL envelope the namenode expects
// once a security layer has been negotiated.
//
// Upstream (v2.4.0 through v2.12.0) implements only readResponse, inheriting
// the unwrapped writeRequest from basicTransport. That makes a client on an
// auth-int or auth-conf connection unwrap what it receives while sending in
// the clear, which the namenode cannot parse. See PATCHES.md.
//
// The envelope mirrors readResponse exactly: the ordinary request packet
// becomes the wrap token's payload, and the token travels inside an
// RpcSaslProto in WRAP state, addressed to the SASL call id.
func (t *saslTransport) writeRequest(w io.Writer, method string, requestID int32, req proto.Message) error {
	rrh := newRPCRequestHeader(requestID, t.clientID)
	rh := t.requestHeader(method)

	inner, err := makeRPCPacket(rrh, rh, req)
	if err != nil {
		return err
	}

	t.seqNum++

	var tokenBytes []byte
	if t.privacy {
		// auth-conf needs a genuine RFC 4121 section 4.2.4 sealed token.
		// gokrb5 builds only the unsealed layout, so it is constructed here.
		tokenBytes, err = sealWrapToken(t.sessionKey, t.seqNum, inner)
		if err != nil {
			return err
		}
	} else {
		token, err := gssapi.NewInitiatorWrapToken(inner, t.sessionKey)
		if err != nil {
			return err
		}
		// Re-stamp the sequence number and recompute the checksum over it; the
		// checksum covers the sequence field, so setting one without the other
		// produces a token the peer rejects as corrupt.
		token.SndSeqNum = t.seqNum
		token.CheckSum = nil
		if err := token.SetCheckSum(t.sessionKey, keyusage.GSSAPI_INITIATOR_SEAL); err != nil {
			return err
		}
		tokenBytes, err = token.Marshal()
		if err != nil {
			return err
		}
	}

	wrapped := &hadoop.RpcSaslProto{
		State: hadoop.RpcSaslProto_WRAP.Enum(),
		Token: tokenBytes,
	}
	outer, err := makeRPCPacket(newRPCRequestHeader(saslRpcCallId, t.clientID), wrapped)
	if err != nil {
		return err
	}
	_, err = w.Write(outer)
	return err
}

// readResponse reads a SASL-wrapped RPC response.
func (t *saslTransport) readResponse(r io.Reader, method string, requestID int32, resp proto.Message) error {
	// First, read the sasl payload as a standard rpc response.
	sasl := hadoop.RpcSaslProto{}
	err := t.basicTransport.readResponse(r, method, saslRpcCallId, &sasl)
	if err != nil {
		return err
	} else if sasl.GetState() != hadoop.RpcSaslProto_WRAP {
		return fmt.Errorf("unexpected SASL state: %s", sasl.GetState().String())
	}

	rrh := &hadoop.RpcResponseHeaderProto{}

	if t.privacy {
		// A sealed token, not an unsealed one carrying ciphertext: upstream
		// reads it the latter way, which no Java peer produces.
		decrypted, err := openWrapToken(t.sessionKey, sasl.GetToken())
		if err != nil {
			return err
		}

		err = readRPCPacketFromSlice(decrypted, rrh, resp)
		if err != nil {
			return err
		}
	} else {
		var wrapToken gssapi.WrapToken
		if err := wrapToken.Unmarshal(sasl.GetToken(), true); err != nil {
			return err
		}
		// Verify the checksum; the blob is just a normal RPC response.
		ok, err := wrapToken.Verify(t.sessionKey, keyusage.GSSAPI_ACCEPTOR_SEAL)
		if err != nil {
			return fmt.Errorf("unverifiable message from namenode: %w", err)
		}
		if !ok {
			return fmt.Errorf("unverifiable message from namenode: checksum mismatch")
		}

		err = readRPCPacketFromSlice(wrapToken.Payload, rrh, resp)
		if err != nil {
			return err
		}
	}

	if int32(rrh.GetCallId()) != requestID {
		return errUnexpectedSequenceNumber
	} else if rrh.GetStatus() != hadoop.RpcResponseHeaderProto_SUCCESS {
		return &NamenodeError{
			method:    method,
			message:   rrh.GetErrorMsg(),
			code:      int(rrh.GetErrorDetail()),
			exception: rrh.GetExceptionClassName(),
		}
	}

	return nil
}
