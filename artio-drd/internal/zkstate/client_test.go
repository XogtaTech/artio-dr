package zkstate

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"
)

func TestSplitServersTrimsAndDropsEmptyEntries(t *testing.T) {
	got := splitServers(" zk1:2181, ,zk2:2181 ")
	want := []string{"zk1:2181", "zk2:2181"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("servers = %#v, want %#v", got, want)
	}
}

func TestWatermarkJSONMatchesJavaStateContract(t *testing.T) {
	watermarks := Watermarks{
		LastHDFSTxID:   41,
		LastHMSEventID: 17,
		UpdatedAt:      time.Date(2026, 8, 1, 12, 0, 0, 0, time.UTC),
	}
	payload, err := json.Marshal(watermarks)
	if err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(payload, &document); err != nil {
		t.Fatal(err)
	}
	if document["lastHdfsTxId"] != float64(41) || document["lastHmsEventId"] != float64(17) {
		t.Fatalf("unexpected watermark contract: %s", payload)
	}
}

func TestPerStreamWatermarkUpdatesPreservePeerCheckpoint(t *testing.T) {
	initial := Watermarks{LastHDFSTxID: 41, LastHMSEventID: 17}
	hdfsTime := time.Date(2026, 8, 1, 13, 0, 0, 0, time.UTC)
	hmsTime := hdfsTime.Add(time.Minute)

	afterHDFS := initial.WithHDFS(42, hdfsTime)
	if afterHDFS.LastHDFSTxID != 42 || afterHDFS.LastHMSEventID != 17 || !afterHDFS.UpdatedAt.Equal(hdfsTime) {
		t.Fatalf("HDFS update changed peer checkpoint: %#v", afterHDFS)
	}
	afterHMS := afterHDFS.WithHMS(18, hmsTime)
	if afterHMS.LastHDFSTxID != 42 || afterHMS.LastHMSEventID != 18 || !afterHMS.UpdatedAt.Equal(hmsTime) {
		t.Fatalf("HMS update changed peer checkpoint: %#v", afterHMS)
	}
}

// Stored watermarks are read strictly: a missing position would read as zero
// and move the stream's resume point, so any other shape is refused.
func TestWatermarksInAnyOtherShapeAreRefused(t *testing.T) {
	for _, payload := range []string{
		`{"lastHmsEventId":7,"updatedAt":"2026-12-01T12:00:00Z"}`,
		`{"lastHdfsTxId":5,"lastHmsEventId":7}`,
		`{"lastHdfsTxId":null,"lastHmsEventId":7,"updatedAt":"2026-12-01T12:00:00Z"}`,
		`{"lastHdfsTxId":5,"lastHmsEventId":7,"updatedAt":"2026-12-01T12:00:00Z","hdfsTxId":9}`,
		`{"lastHdfsTxId":5,"lastHmsEventId":7,"updatedAt":"2026-12-01T12:00:00Z"} {}`,
	} {
		if _, err := DecodeWatermarks([]byte(payload)); err == nil {
			t.Errorf("accepted %s", payload)
		}
	}
	got, err := DecodeWatermarks([]byte(`{"lastHdfsTxId":5,"lastHmsEventId":7,"updatedAt":"2026-12-01T12:00:00Z"}`))
	if err != nil || got.LastHDFSTxID != 5 || got.LastHMSEventID != 7 || got.UpdatedAt.IsZero() {
		t.Fatalf("got %+v, %v", got, err)
	}
	// What this daemon writes, it reads back.
	payload, _ := json.Marshal(Watermarks{LastHDFSTxID: -1, LastHMSEventID: 3, UpdatedAt: time.Unix(0, 0).UTC()})
	if _, err := DecodeWatermarks(payload); err != nil {
		t.Fatal(err)
	}
}
