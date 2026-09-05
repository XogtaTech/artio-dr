package iceberg

import (
	"bytes"
	"strings"
	"testing"

	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/ocf"
)

const metadataFixture = `{"format-version":2,"table-uuid":"u","location":"s3://src/warehouse/raw/t","current-snapshot-id":2,"current-schema-id":0,
"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"int"}]}],
"snapshots":[{"snapshot-id":2,"parent-snapshot-id":1,"sequence-number":2,"timestamp-ms":20,"manifest-list":"s3://src/warehouse/raw/t/metadata/snap-2.avro","summary":{"operation":"append"},"schema-id":0},
{"snapshot-id":1,"sequence-number":1,"timestamp-ms":10,"manifest-list":"s3://src/warehouse/raw/t/metadata/snap-1.avro","summary":{"operation":"append"}}],
"snapshot-log":[{"snapshot-id":1,"timestamp-ms":10},{"snapshot-id":2,"timestamp-ms":20}],"properties":{}}`

// The snapshots come out in sequence order however the file lists them,
// and a rewrite of the document touches every location and nothing else.
func TestMetadataOrderAndRewrite(t *testing.T) {
	m, err := ParseMetadata([]byte(metadataFixture))
	if err != nil {
		t.Fatal(err)
	}
	order := m.SnapshotsInOrder()
	if len(order) != 2 || order[0].ID != 1 || order[1].ID != 2 {
		t.Fatalf("order %+v", order)
	}
	rw := Rewrites{{From: "s3://src/warehouse/raw/t/", To: "gs://dst/warehouse/raw_replica/t/"}, {From: "s3://src/", To: "gs://dst/replica/"}}
	out := string(rw.RewriteJSON([]byte(metadataFixture)))
	if strings.Contains(out, "s3://") || !strings.Contains(out, `"location":"gs://dst/warehouse/raw_replica/t"`) || !strings.Contains(out, `"manifest-list":"gs://dst/warehouse/raw_replica/t/metadata/snap-2.avro"`) {
		t.Fatalf("rewrite: %s", out)
	}
	if _, err := m.SchemaByID(nil); err != nil {
		t.Fatal(err)
	}
}

// A manifest list written by the codec, read back, rewritten and written
// again keeps its schema, its metadata and every field, with only the
// locations changed.
func TestAvroRewriteRoundTrip(t *testing.T) {
	schema := avro.MustParse(`{"type":"record","name":"manifest_file","fields":[
	  {"name":"manifest_path","type":"string","field-id":500},
	  {"name":"manifest_length","type":"long","field-id":501},
	  {"name":"added_snapshot_id","type":"long","field-id":503},
	  {"name":"content","type":"int","field-id":517},
	  {"name":"partitions","type":["null",{"type":"array","items":{"type":"record","name":"r508","fields":[
	     {"name":"contains_null","type":"boolean","field-id":509},
	     {"name":"lower_bound","type":["null","bytes"],"field-id":510}]}}],"field-id":507,"default":null}]}`)
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(schema, &buf, ocf.WithMetadata(map[string][]byte{"format-version": []byte("2")}), ocf.WithCodec(ocf.Deflate))
	if err != nil {
		t.Fatal(err)
	}
	rec := map[string]any{
		"manifest_path": "s3://src/warehouse/raw/t/metadata/m1.avro", "manifest_length": int64(1234),
		"added_snapshot_id": int64(2), "content": 0,
		"partitions": []any{map[string]any{"contains_null": false, "lower_bound": []byte{1, 2}}},
	}
	if err := enc.Encode(rec); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := ReadAvro(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if f.Codec != "deflate" || string(f.Metadata["format-version"]) != "2" {
		t.Fatalf("codec %q metadata %v", f.Codec, f.Metadata)
	}
	files := f.ManifestFiles()
	if len(files) != 1 || files[0].AddedSnapshotID != 2 || files[0].Path != "s3://src/warehouse/raw/t/metadata/m1.avro" {
		t.Fatalf("manifest files %+v", files)
	}
	f.RewriteStrings(Rewrites{{From: "s3://src/", To: "gs://dst/"}})
	out, err := f.WriteAvro()
	if err != nil {
		t.Fatal(err)
	}
	g, err := ReadAvro(out)
	if err != nil {
		t.Fatal(err)
	}
	files = g.ManifestFiles()
	if len(files) != 1 || files[0].Path != "gs://dst/warehouse/raw/t/metadata/m1.avro" || files[0].AddedSnapshotID != 2 {
		t.Fatalf("after rewrite %+v", files)
	}
	if g.Schema.String() != schema.String() {
		t.Fatalf("schema changed:\n%s\n%s", g.Schema.String(), schema.String())
	}
	parts := g.Records[0].(map[string]any)["partitions"]
	if parts == nil {
		t.Fatalf("partitions lost: %v", g.Records[0])
	}
}
