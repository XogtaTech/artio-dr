package hmsthrift

import (
	"strings"
	"testing"

	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	krbtypes "github.com/jcmturner/gokrb5/v8/types"
)

// acceptorFrame builds an auth-int frame the way the metastore would: signed
// under the acceptor key usage, which is the direction unwrap verifies.
func acceptorFrame(t *testing.T, key krbtypes.EncryptionKey, seq uint64, payload string) []byte {
	t.Helper()
	tok, err := gssapi.NewInitiatorWrapToken([]byte(payload), key)
	if err != nil {
		t.Fatalf("build token: %v", err)
	}
	tok.Flags |= 0x01 // SentByAcceptor
	tok.SndSeqNum = seq
	tok.CheckSum = nil
	if err := tok.SetCheckSum(key, keyusage.GSSAPI_ACCEPTOR_SEAL); err != nil {
		t.Fatalf("sign token: %v", err)
	}
	b, err := tok.Marshal()
	if err != nil {
		t.Fatalf("marshal token: %v", err)
	}
	return b
}

// A checksum proves a frame came from the metastore. It does not prove the
// frame belongs at this point in the stream: without a sequence check a
// recorded frame can be replayed, or two frames reordered, and every one of
// them still verifies.
func TestReplayedFrameIsRefused(t *testing.T) {
	key := testSessionKey(t)
	conn := &saslFrameConn{layer: layerIntegrity, sessionKey: key}
	frames := [][]byte{
		acceptorFrame(t, key, 1, "one"),
		acceptorFrame(t, key, 2, "two"),
		acceptorFrame(t, key, 3, "three"),
	}
	for i, f := range frames {
		if _, err := conn.unwrap(f); err != nil {
			t.Fatalf("frame %d in order: %v", i, err)
		}
	}
	if _, err := conn.unwrap(frames[2]); err == nil {
		t.Fatal("a replayed frame was accepted")
	} else if !strings.Contains(err.Error(), "sequence") {
		t.Fatalf("refused for the wrong reason: %v", err)
	}
}

// Reordering is the same defect seen from the other side: frame two verifies
// perfectly well, it simply is not the frame that belongs here.
func TestReorderedFrameIsRefused(t *testing.T) {
	key := testSessionKey(t)
	conn := &saslFrameConn{layer: layerIntegrity, sessionKey: key}
	if _, err := conn.unwrap(acceptorFrame(t, key, 2, "two")); err == nil {
		t.Fatal("a frame out of order was accepted")
	}
}

// Peers disagree about whether the first frame is numbered zero or one, so the
// counter re-bases once — but only on the very first frame, and never again.
func TestFirstFrameMayBeZeroButOnlyOnce(t *testing.T) {
	conn := &saslFrameConn{}
	if err := conn.checkRecvSeq(0); err != nil {
		t.Fatalf("a peer starting at zero must be tolerated: %v", err)
	}
	if err := conn.checkRecvSeq(1); err != nil {
		t.Fatalf("the second frame should be one: %v", err)
	}
	if err := conn.checkRecvSeq(0); err == nil {
		t.Fatal("re-basing a second time would reopen the replay window")
	}
}
