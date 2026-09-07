package iceberg

import (
	"bytes"
	"strings"
	"testing"
	"unicode/utf8"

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

// An Iceberg manifest is written almost entirely in the extras Avro's
// canonical form throws away: field-id on every field, and logicalType "map"
// on the arrays of key/value records that hold column_sizes, value_counts and
// the bounds. A rewritten manifest that loses them is refused by a reader
// that expects a map and finds an array — which is what Databricks does with
// one — so what the copy's header says has to be what the source's said.
func TestAvroRewriteKeepsWhatTheCanonicalFormDrops(t *testing.T) {
	const schemaJSON = `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"column_sizes","type":["null",{"type":"array","logicalType":"map","items":{
	     "type":"record","name":"k117_v118","fields":[
	       {"name":"key","type":"int","field-id":117},
	       {"name":"value","type":"long","field-id":118}]}}],"field-id":108,"default":null}]}`
	schema := avro.MustParse(schemaJSON)
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(schema, &buf, ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler))
	if err != nil {
		t.Fatal(err)
	}
	if err := enc.Encode(map[string]any{"status": 1,
		"column_sizes": []any{map[string]any{"key": 1, "value": int64(64)}}}); err != nil {
		t.Fatal(err)
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := ReadAvro(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	out, err := f.WriteAvro()
	if err != nil {
		t.Fatal(err)
	}
	written := headerSchemaOf(t, out)
	if !strings.Contains(written, `"logicalType":"map"`) {
		t.Fatalf("the copy's header lost the map logical type: %s", written)
	}
	for _, want := range []string{`"field-id":0`, `"field-id":108`, `"field-id":117`, `"field-id":118`} {
		if !strings.Contains(written, want) {
			t.Fatalf("the copy's header lost %s: %s", want, written)
		}
	}
}

// headerSchemaOf is the schema an Avro container file declares, as text.
func headerSchemaOf(t *testing.T, body []byte) string {
	t.Helper()
	dec, err := ocf.NewDecoder(bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	raw, ok := dec.Metadata()["avro.schema"]
	if !ok {
		t.Fatal("the file's header names no schema")
	}
	return string(raw)
}

// The default metrics mode truncates a string bound to sixteen, and a writer
// that counts bytes rather than code points leaves one ending in half a
// character. Databricks reads a string bound as UTF-8 and refuses the whole
// commit; the copy is the last place the bound can be put right.
func TestRepairStringBounds(t *testing.T) {
	const schemaJSON = `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"data_file","type":{"type":"record","name":"r2","fields":[
	    {"name":"file_path","type":"string","field-id":100},
	    {"name":"file_size_in_bytes","type":"long","field-id":104},
	    {"name":"lower_bounds","type":["null",{"type":"array","logicalType":"map","items":{
	       "type":"record","name":"k1_v1","fields":[
	         {"name":"key","type":"int","field-id":126},
	         {"name":"value","type":"bytes","field-id":127}]}}],"field-id":125,"default":null},
	    {"name":"upper_bounds","type":["null",{"type":"array","logicalType":"map","items":{
	       "type":"record","name":"k2_v2","fields":[
	         {"name":"key","type":"int","field-id":129},
	         {"name":"value","type":"bytes","field-id":130}]}}],"field-id":128,"default":null}]},
	   "field-id":2}]}`
	// The phone column, field 10, truncated mid-bullet; the business_date
	// column, field 15, four little-endian bytes that are not UTF-8 either
	// and are none of this repair's business.
	lowPhone := []byte("•-•••-\xe2\x80")
	upPhone := []byte("•-•••-\xe2\x80")
	date := []byte{0xdc, 0x50, 0x00, 0x00}
	rec := map[string]any{"status": 1, "data_file": map[string]any{
		"file_path": "s3://lake/landed/a.parquet", "file_size_in_bytes": int64(10),
		"lower_bounds": []any{
			map[string]any{"key": 10, "value": lowPhone},
			map[string]any{"key": 15, "value": date}},
		"upper_bounds": []any{
			map[string]any{"key": 10, "value": upPhone},
			map[string]any{"key": 15, "value": date}}}}
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(schemaJSON), &buf, ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler))
	if err != nil {
		t.Fatal(err)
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
	if n := f.RepairStringBounds(map[int]bool{10: true}); n != 2 {
		t.Fatalf("%d bounds repaired, want 2", n)
	}
	out, err := f.WriteAvro()
	if err != nil {
		t.Fatal(err)
	}
	g, err := ReadAvro(out)
	if err != nil {
		t.Fatal(err)
	}
	df, _ := field(g.Records[0], "data_file").(map[string]any)
	for _, which := range []string{"lower_bounds", "upper_bounds"} {
		union, _ := df[which].(map[string]any)
		for _, held := range union {
			for _, e := range held.([]any) {
				entry := e.(map[string]any)
				value := entry["value"].([]byte)
				key := int(asInt64(entry["key"]))
				if key == 15 {
					if !bytes.Equal(value, date) {
						t.Fatalf("%s: the date bound was touched: %v", which, value)
					}
					continue
				}
				if !utf8.Valid(value) {
					t.Fatalf("%s: the string bound is still not UTF-8: %q", which, value)
				}
				if which == "lower_bounds" && string(value) != "•-•••-" {
					t.Fatalf("lower bound %q, want the whole characters that were there", value)
				}
				// The upper bound has to stay above everything it was above,
				// so the last character it can carry is raised.
				if which == "upper_bounds" && string(value) <= "•-•••-•" {
					t.Fatalf("upper bound %q is no longer above what it bounded", value)
				}
			}
		}
	}
}

// An upper bound with nothing left to raise is dropped rather than made
// wrong; a reader with no upper bound reads the file instead of skipping it.
func TestRaisedPrefixGivesUpRatherThanLie(t *testing.T) {
	if _, ok := raisedPrefix([]byte{0xe2}); ok {
		t.Fatal("a bound that is nothing but a broken character produced an upper bound")
	}
	got, ok := raisedPrefix([]byte("ab\xe2\x80"))
	if !ok || string(got) != "ac" {
		t.Fatalf("raisedPrefix: %q %v, want \"ac\"", got, ok)
	}
}

// A metadata file's write.data.path says where that table's files are kept,
// and a replica's are somewhere else. BigLake refuses the property outright.
func TestWithoutProperties(t *testing.T) {
	const doc = `{"format-version":2,"location":"gs://l/t","properties":{
	  "write.data.path":"abfss://uc@a.dfs.core.windows.net/ws/tables/t1",
	  "write.metadata.path":"abfss://uc@a.dfs.core.windows.net/ws/tables/t1/_iceberg/metadata",
	  "gc.enabled":"false"}}`
	out, err := WithoutProperties([]byte(doc), "write.data.path", "write.metadata.path")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(out), "write.data.path") || strings.Contains(string(out), "write.metadata.path") {
		t.Fatalf("the storage paths are still there: %s", out)
	}
	if !strings.Contains(string(out), `"gc.enabled":"false"`) {
		t.Fatalf("another property was lost: %s", out)
	}
	// A document with none of them is handed back as it is, so a replica of a
	// table that never had them is byte for byte what it always was.
	plain := []byte(`{"format-version":2,"properties":{"gc.enabled":"false"}}`)
	same, err := WithoutProperties(plain, "write.data.path")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(same, plain) {
		t.Fatalf("a document with none of them was rewritten: %s", same)
	}
}

// A metadata file may arrive compressed — every one Unity Catalog writes is.
func TestGzippedMetadataIsRead(t *testing.T) {
	zipped, err := GzipMetadata([]byte(metadataFixture))
	if err != nil {
		t.Fatal(err)
	}
	if !Gzipped(zipped) {
		t.Fatal("the compressed metadata does not look compressed")
	}
	m, err := ParseMetadata(zipped)
	if err != nil {
		t.Fatalf("ParseMetadata of a compressed file: %v", err)
	}
	if m.Location != "s3://src/warehouse/raw/t" {
		t.Fatalf("location %q", m.Location)
	}
}
