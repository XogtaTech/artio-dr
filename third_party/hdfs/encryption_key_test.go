package hdfs

import (
	"strings"
	"testing"

	hdfs "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

// RequireEncryption proves a zone exists. It does not prove the zone is the
// intended one, so a DR zone rebuilt against the primary's key would pass and
// the copy would no longer be key-disjoint.
func TestExpectedEncryptionKeyRejectsAForeignZone(t *testing.T) {
	client := &Client{options: ClientOptions{ExpectedEncryptionKey: "dr-key"}}
	info := &hdfs.FileEncryptionInfoProto{KeyName: proto.String("primary-key")}

	err := client.checkEncryptionKey(info)
	if err == nil {
		t.Fatal("a zone under the primary's key was accepted as the DR zone")
	}
	for _, want := range []string{"primary-key", "dr-key"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error should name both keys, got: %v", err)
		}
	}
}

func TestExpectedEncryptionKeyAcceptsTheIntendedZone(t *testing.T) {
	client := &Client{options: ClientOptions{ExpectedEncryptionKey: "dr-key"}}
	info := &hdfs.FileEncryptionInfoProto{KeyName: proto.String("dr-key")}
	if err := client.checkEncryptionKey(info); err != nil {
		t.Fatalf("the intended zone was rejected: %v", err)
	}
}

// Unset means unchecked: the option is opt-in and must not disturb clusters
// that use one key everywhere.
func TestExpectedEncryptionKeyUnsetChecksNothing(t *testing.T) {
	client := &Client{options: ClientOptions{}}
	info := &hdfs.FileEncryptionInfoProto{KeyName: proto.String("anything")}
	if err := client.checkEncryptionKey(info); err != nil {
		t.Fatalf("unset should not check: %v", err)
	}
}

// RequireEncryption fails a file the namenode places in no zone.
func TestRequireEncryptionRejectsAFileOutsideAnyZone(t *testing.T) {
	client := &Client{options: ClientOptions{RequireEncryption: true}}
	if err := client.checkEncryptionZone(nil); err == nil {
		t.Fatal("a file outside any zone passed RequireEncryption")
	}
	if err := (&Client{}).checkEncryptionZone(nil); err != nil {
		t.Fatalf("RequireEncryption unset should not check: %v", err)
	}
}

func TestEncryptionZoneCheckAppliesTheExpectedKey(t *testing.T) {
	client := &Client{options: ClientOptions{RequireEncryption: true, ExpectedEncryptionKey: "dr-key"}}
	if err := client.checkEncryptionZone(&hdfs.FileEncryptionInfoProto{KeyName: proto.String("primary-key")}); err == nil {
		t.Fatal("a zone under another key passed")
	}
	if err := client.checkEncryptionZone(&hdfs.FileEncryptionInfoProto{KeyName: proto.String("dr-key")}); err != nil {
		t.Fatalf("the intended zone was rejected: %v", err)
	}
}
