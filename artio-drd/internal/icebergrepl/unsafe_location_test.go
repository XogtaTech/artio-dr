package icebergrepl

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
	"github.com/xogtatech/avro/v2"
	"github.com/xogtatech/avro/v2/ocf"
)

// The pentest of 2026-12-21 (E-4), through the replicator: a table whose
// metadata file, manifest list or manifest names an owned location that would
// step outside the replica is skipped as unsafe-location — nothing of it is
// committed, the refusal is recorded in the state file, and the same metadata
// is not tried again — while every other table keeps replicating.

const (
	ulSrcLoc  = "s3://lake/raw/ledger"
	ulSrcMeta = "s3://lake/raw/ledger/metadata/v1.json"
)

type countingStore struct {
	*memStore
	gets atomic.Int64
}

func (c *countingStore) Get(ctx context.Context, key string) ([]byte, error) {
	c.gets.Add(1)
	return c.memStore.Get(ctx, key)
}

func ulAvro(t *testing.T, schemaJSON string, recs ...map[string]any) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(schemaJSON), &buf,
		ocf.WithMetadata(map[string][]byte{"format-version": []byte("2")}))
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range recs {
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func ulManifestList(t *testing.T, manifest string) []byte {
	return ulAvro(t, `{"type":"record","name":"manifest_file","fields":[
	  {"name":"manifest_path","type":"string","field-id":500},
	  {"name":"manifest_length","type":"long","field-id":501},
	  {"name":"added_snapshot_id","type":"long","field-id":503},
	  {"name":"content","type":"int","field-id":517}]}`,
		map[string]any{"manifest_path": manifest, "manifest_length": int64(1), "added_snapshot_id": int64(1), "content": 0})
}

func ulManifest(t *testing.T, dataFile string) []byte {
	return ulAvro(t, `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"data_file","type":{"type":"record","name":"r2","fields":[
	     {"name":"content","type":"int","field-id":134},
	     {"name":"file_path","type":"string","field-id":100},
	     {"name":"file_size_in_bytes","type":"long","field-id":104}]},"field-id":2}]}`,
		map[string]any{"status": 1, "data_file": map[string]any{"content": 0, "file_path": dataFile, "file_size_in_bytes": int64(4)}})
}

func ulMetadata(manifestList string) []byte {
	body := string(emptyTableMetadata(ulSrcLoc))
	body = strings.Replace(body, `"current-snapshot-id": -1`, `"current-snapshot-id": 1`, 1)
	body = strings.Replace(body, `"snapshots": []`, `"snapshots": [{"snapshot-id": 1, "sequence-number": 1,
	  "timestamp-ms": 1757289600000, "manifest-list": `+jsonString(manifestList)+`, "summary": {"operation": "append"}, "schema-id": 0}]`, 1)
	return []byte(body)
}

// ulTable lays one table out in the source store, naming whatever it is
// given; anything left empty is the safe default.
type ulTable struct{ metadata, list, manifest, data string }

func (tb ulTable) withDefaults() ulTable {
	if tb.metadata == "" {
		tb.metadata = ulSrcMeta
	}
	if tb.list == "" {
		tb.list = ulSrcLoc + "/metadata/snap-1.avro"
	}
	if tb.manifest == "" {
		tb.manifest = ulSrcLoc + "/metadata/m1.avro"
	}
	if tb.data == "" {
		tb.data = ulSrcLoc + "/data/00000.parquet"
	}
	return tb
}

func ulKey(location string) string { return strings.TrimPrefix(location, "s3://lake/") }

func ulReplicator(t *testing.T, tb ulTable) (*Replicator, *countingStore, *memStore, *fakeTarget, string) {
	t.Helper()
	tb = tb.withDefaults()
	ctx := context.Background()
	src := &countingStore{memStore: newMemStore()}
	for key, body := range map[string][]byte{
		ulKey(tb.metadata): ulMetadata(tb.list),
		ulKey(tb.list):     ulManifestList(t, tb.manifest),
		ulKey(tb.manifest): ulManifest(t, tb.data),
		ulKey(tb.data):     []byte("PAR1"),
	} {
		if err := src.memStore.Put(ctx, key, body, ""); err != nil {
			t.Fatal(err)
		}
	}
	dst := newMemStore()
	target := &fakeTarget{loaded: map[string]*iceberg.TableMetadata{}}
	path := filepath.Join(t.TempDir(), "state.json")
	r := &Replicator{
		Config:   Config{StateFile: path},
		Source:   &fakeSource{tables: []TableRef{{Namespace: "raw", Name: "ledger", MetadataLocation: tb.metadata}}},
		Target:   target,
		SrcStore: src,
		DstStore: dst,
		Log:      log.New(io.Discard, "", 0),
	}
	r.Config.Source.Store.Kind = "s3"
	r.Config.Source.Store.Bucket = "lake"
	r.Config.Source.Namespaces = []string{"raw"}
	r.Config.Target.Store.Kind = "s3"
	r.Config.Target.Store.Bucket = "lake-dr"
	r.Config.Target.Catalog.Location = "s3://lake-dr/warehouse"
	if err := r.loadState(); err != nil {
		t.Fatal(err)
	}
	return r, src, dst, target, path
}

var ulUnsafeTails = []string{
	"/../../../../etc/passwd",
	"/x/../../../../other/f",
	"/./x",
	"/x//y",
	"/%2e%2e/%2e%2e/x",
	"/%2E%2E/x",
	"/x%2f..%2f..%2fy",
	"/%252e%252e/x",
	"/%25%32%65%25%32%65/x",
	`/x\..`,
}

func TestAnUnsafeLocationAnywhereSkipsTheTableAndCommitsNothing(t *testing.T) {
	for _, tail := range ulUnsafeTails {
		for name, tb := range map[string]ulTable{
			"metadata pointer": {metadata: ulSrcLoc + "/metadata" + tail},
			"manifest list":    {list: ulSrcLoc + "/metadata" + tail},
			"manifest":         {manifest: ulSrcLoc + "/metadata" + tail},
			"data file":        {data: ulSrcLoc + "/data" + tail},
			"bucket-level":     {data: "s3://lake" + tail},
		} {
			r, _, dst, target, _ := ulReplicator(t, tb)
			outcomes, err := r.Once(context.Background())
			if err != nil {
				t.Fatalf("%s %q: pass: %v", name, tail, err)
			}
			if len(outcomes) != 1 {
				t.Fatalf("%s %q: outcomes %+v", name, tail, outcomes)
			}
			o := outcomes[0]
			if o.Skipped != SkipUnsafeLocation || o.Err != nil {
				t.Errorf("%s %q: outcome %+v, want skipped as %s", name, tail, o, SkipUnsafeLocation)
			}
			if target.calls != 0 {
				t.Errorf("%s %q: committed %v", name, tail, target.committed)
			}
			for key := range dst.objs {
				if strings.Contains(key, "..") || strings.Contains(key, "//") || strings.Contains(key, "%") ||
					strings.HasSuffix(key, ".json") || strings.HasSuffix(key, ".avro") {
					t.Errorf("%s %q: the target holds %q", name, tail, key)
				}
			}
			if r.state.Tables["raw.ledger"].MetadataLocation != "" {
				t.Errorf("%s %q: a refused table was recorded as replicated", name, tail)
			}
		}
	}
}

// The metadata file's own locations are checked before anything is copied:
// a table refused for one of them lands nothing at all.
func TestAnUnsafeMetadataLocationLandsNothing(t *testing.T) {
	r, _, dst, target, _ := ulReplicator(t, ulTable{list: ulSrcLoc + "/metadata/../../../../other/snap.avro"})
	o := r.ReplicateTable(context.Background(), "raw", "ledger", ulSrcMeta)
	if o.Skipped != SkipUnsafeLocation || target.calls != 0 || len(dst.objs) != 0 {
		t.Fatalf("outcome %+v, commits %d, target objects %v", o, target.calls, dst.objs)
	}
}

// The refusal is recorded in the state file and holds until the pointer
// moves: the same metadata is not read again, and the next metadata is
// replicated as usual and clears the record.
func TestARefusedTableIsRecordedAndNotRetriedUntilItsMetadataMoves(t *testing.T) {
	ctx := context.Background()
	r, src, _, target, path := ulReplicator(t, ulTable{data: ulSrcLoc + "/data/%2e%2e/%2e%2e/x.parquet"})
	if _, err := r.Once(ctx); err != nil {
		t.Fatal(err)
	}
	refused := stateOnDisk(t, path).Refused["raw.ledger"]
	if refused.Reason != SkipUnsafeLocation || refused.MetadataLocation != ulSrcMeta || !strings.Contains(refused.Detail, "%2e%2e") {
		t.Fatalf("state file refusal %+v", refused)
	}
	before := src.gets.Load()
	outcomes, err := r.Once(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if src.gets.Load() != before || len(outcomes) != 1 || outcomes[0].Skipped != SkipUnsafeLocation {
		t.Fatalf("the refused metadata was read again (%d gets) or not reported: %+v", src.gets.Load()-before, outcomes)
	}

	// The table moves on to clean metadata.
	clean := ulTable{metadata: ulSrcLoc + "/metadata/v2.json", list: ulSrcLoc + "/metadata/snap-2.avro",
		manifest: ulSrcLoc + "/metadata/m2.avro"}.withDefaults()
	for key, body := range map[string][]byte{
		ulKey(clean.metadata): ulMetadata(clean.list),
		ulKey(clean.list):     ulManifestList(t, clean.manifest),
		ulKey(clean.manifest): ulManifest(t, clean.data),
		ulKey(clean.data):     []byte("PAR1"),
	} {
		if err := src.memStore.Put(ctx, key, body, ""); err != nil {
			t.Fatal(err)
		}
	}
	r.Source = &fakeSource{tables: []TableRef{{Namespace: "raw", Name: "ledger", MetadataLocation: clean.metadata}}}
	outcomes, err = r.Once(ctx)
	if err != nil || outcomes[0].Err != nil || outcomes[0].Skipped != "" || target.calls != 1 {
		t.Fatalf("clean metadata: %v %+v, commits %d", err, outcomes, target.calls)
	}
	if st := stateOnDisk(t, path); st.Tables["raw.ledger"].MetadataLocation != clean.metadata || len(st.Refused) != 0 {
		t.Fatalf("state after the clean pass: %+v", st)
	}
}

// A location that only looks like the table's — "ledger-evil" beside
// "ledger" — is not the table's: it lands under the replica's bucket prefix
// with its own name, never inside the table's directory.
func TestASiblingDirectoryIsNotTheTables(t *testing.T) {
	r, _, dst, target, _ := ulReplicator(t, ulTable{data: "s3://lake/raw/ledger-evil/x.parquet"})
	o := r.ReplicateTable(context.Background(), "raw", "ledger", ulSrcMeta)
	if o.Err != nil || o.Skipped != "" || target.calls != 1 {
		t.Fatalf("outcome %+v, commits %d", o, target.calls)
	}
	if _, ok := dst.objs["raw/ledger-evil/x.parquet"]; !ok {
		t.Fatalf("the sibling's file did not land at its own key: %v", keysOf(dst))
	}
	for key := range dst.objs {
		if strings.Contains(key, "ledger-evil") && key != "raw/ledger-evil/x.parquet" {
			t.Fatalf("the sibling's file landed at %q", key)
		}
	}
}

func jsonString(s string) string {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return string(b)
}

func keysOf(m *memStore) []string {
	var out []string
	for k := range m.objs {
		out = append(out, k)
	}
	return out
}
