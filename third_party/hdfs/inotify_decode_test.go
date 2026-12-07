package hdfs

import (
	"testing"
	"time"

	hdfsproto "github.com/xogtatech/artio-dr/third_party/hdfs/internal/protocol/hadoop_hdfs"
	"google.golang.org/protobuf/proto"
)

func TestDecodeInotifyCloseAndRename(t *testing.T) {
	timestamp := time.Date(2026, 8, 1, 14, 0, 0, 0, time.UTC)
	closePayload, err := proto.Marshal(&hdfsproto.CloseEventProto{
		Path: proto.String("/warehouse/orders/data.parq"), FileSize: proto.Int64(4096),
		Timestamp: proto.Int64(timestamp.UnixMilli()),
	})
	if err != nil {
		t.Fatal(err)
	}
	closeEvent, err := DecodeInotifyEvent(InotifyEvent{Type: int32(hdfsproto.EventType_EVENT_CLOSE), Contents: closePayload})
	if err != nil {
		t.Fatal(err)
	}
	if closeEvent.Kind != InotifyEventClose || closeEvent.Path != "/warehouse/orders/data.parq" || closeEvent.FileSize != 4096 || !closeEvent.Timestamp.Equal(timestamp) {
		t.Fatalf("unexpected CLOSE event: %#v", closeEvent)
	}

	renamePayload, err := proto.Marshal(&hdfsproto.RenameEventProto{
		SrcPath: proto.String("/warehouse/staging"), DestPath: proto.String("/warehouse/archive"),
		Timestamp: proto.Int64(timestamp.UnixMilli()),
	})
	if err != nil {
		t.Fatal(err)
	}
	renameEvent, err := DecodeInotifyEvent(InotifyEvent{Type: int32(hdfsproto.EventType_EVENT_RENAME), Contents: renamePayload})
	if err != nil {
		t.Fatal(err)
	}
	if renameEvent.Kind != InotifyEventRename || renameEvent.Path != "/warehouse/staging" || renameEvent.DestPath != "/warehouse/archive" {
		t.Fatalf("unexpected RENAME event: %#v", renameEvent)
	}
}

func TestDecodeInotifyRejectsMalformedKnownPayload(t *testing.T) {
	_, err := DecodeInotifyEvent(InotifyEvent{Type: int32(hdfsproto.EventType_EVENT_CLOSE), Contents: []byte{0xff}})
	if err == nil {
		t.Fatal("expected malformed CLOSE payload to fail")
	}
}

func TestDecodeInotifyRejectsKnownPayloadWithoutRequiredPath(t *testing.T) {
	_, err := DecodeInotifyEvent(InotifyEvent{Type: int32(hdfsproto.EventType_EVENT_CREATE), Contents: []byte{}})
	if err == nil {
		t.Fatal("expected CREATE without a path to fail")
	}
}

func TestDecodeInotifyPreservesUnknownType(t *testing.T) {
	event, err := DecodeInotifyEvent(InotifyEvent{Type: 99, Contents: []byte{0xff}})
	if err != nil {
		t.Fatal(err)
	}
	if event.Kind != InotifyEventUnknown {
		t.Fatalf("kind = %q, want UNKNOWN", event.Kind)
	}
}
