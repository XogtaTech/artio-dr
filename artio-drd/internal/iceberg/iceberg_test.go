package iceberg

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/xogtatech/avro/v2"
	"github.com/xogtatech/avro/v2/ocf"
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
	rewritten, err := rw.RewriteJSON([]byte(metadataFixture))
	if err != nil {
		t.Fatal(err)
	}
	out := string(rewritten)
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
	if err := f.RewriteStrings(Rewrites{{From: "s3://src/", To: "gs://dst/"}}); err != nil {
		t.Fatal(err)
	}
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

// An Iceberg manifest's schema is not the writer's to choose, and half of
// what the specification fixes lives in the properties Avro's canonical form
// is defined to drop. A source written that way leaves the six maps of a
// manifest entry looking like plain arrays of a two-field record, and a
// reader that goes by the specification refuses the copy with "Not a list
// type: map<int, long>".
func TestRepairManifestSchema(t *testing.T) {
	// The canonical form of a manifest entry's column_sizes and bounds: no
	// logicalType, no field-id, and the key/value record still named for the
	// ids it lost.
	const stripped = `{"name":"manifest_entry","type":"record","fields":[
	  {"name":"status","type":"int"},
	  {"name":"data_file","type":{"name":"r2","type":"record","fields":[
	    {"name":"file_path","type":"string"},
	    {"name":"column_sizes","type":["null",{"type":"array","items":{"name":"k117_v118","type":"record",
	       "fields":[{"name":"key","type":"int"},{"name":"value","type":"long"}]}}]},
	    {"name":"lower_bounds","type":["null",{"type":"array","items":{"name":"k126_v127","type":"record",
	       "fields":[{"name":"key","type":"int"},{"name":"value","type":"bytes"}]}}]},
	    {"name":"split_offsets","type":["null",{"type":"array","items":"long"}]}]}}]}`
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(stripped), &buf)
	if err != nil {
		t.Fatal(err)
	}
	rec := map[string]any{"status": 1, "data_file": map[string]any{
		"file_path":     "s3://lake/a.parquet",
		"column_sizes":  []any{map[string]any{"key": 1, "value": int64(64)}},
		"lower_bounds":  []any{map[string]any{"key": 1, "value": []byte("a")}},
		"split_offsets": []any{int64(4)}}}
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
	// Two maps and no more: split_offsets is a list of longs and stays one.
	// Two maps, and the ids the specification gives every field it names.
	if n := f.RepairManifestSchema(); n < 2 {
		t.Fatalf("%d annotations restored, want the two maps at least", n)
	}
	out, err := f.WriteAvro()
	if err != nil {
		t.Fatal(err)
	}
	written := headerSchemaOf(t, out)
	if got := strings.Count(written, `"logicalType":"map"`); got != 2 {
		t.Fatalf("%d maps in the copy's header, want 2: %s", got, written)
	}
	// And the ids, by the specification: status is 0, column_sizes 108 with
	// key 117 and value 118, lower_bounds 125 with 126 and 127.
	for _, want := range []string{`"field-id":0`, `"field-id":108`, `"field-id":117`,
		`"field-id":118`, `"field-id":125`, `"field-id":126`, `"field-id":127`, `"field-id":132`} {
		if !strings.Contains(written, want) {
			t.Fatalf("the copy's header is missing %s: %s", want, written)
		}
	}
	if !strings.Contains(written, `"element-id":133`) {
		t.Fatalf("split_offsets lost its element id: %s", written)
	}
	if strings.Contains(written, `{"type":"array","items":"long","logicalType":"map"}`) {
		t.Fatalf("a list of longs was called a map: %s", written)
	}
	// And it still reads back, with its records intact.
	g, err := ReadAvro(out)
	if err != nil {
		t.Fatalf("the repaired copy does not read: %v", err)
	}
	if len(g.Records) != 1 {
		t.Fatalf("%d records, want 1", len(g.Records))
	}
	df, _ := field(g.Records[0], "data_file").(map[string]any)
	if got, _ := df["file_path"].(string); got != "s3://lake/a.parquet" {
		t.Fatalf("file_path %q", got)
	}
	// A manifest that already says so is left alone, on every target.
	h, err := ReadAvro(out)
	if err != nil {
		t.Fatal(err)
	}
	if n := h.RepairManifestSchema(); n != 0 {
		t.Fatalf("%d annotations added to a manifest that was already right", n)
	}
}

// The specification's ids are not remembered, they are checked. Point
// ARTIO_TEST_AVRO at a manifest or a manifest list that a writer wrote in
// full, and every id this package would restore must be the id that file
// already carries — no more, and none different.
func TestManifestSchemaIDsMatchAWriterThatWroteThemAll(t *testing.T) {
	path := os.Getenv("ARTIO_TEST_AVRO")
	if path == "" {
		t.Skip("set ARTIO_TEST_AVRO to a well-formed Iceberg manifest to run this")
	}
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	f, err := ReadAvro(body)
	if err != nil {
		t.Fatal(err)
	}
	// Nothing to restore: the file already says everything.
	if n := f.RepairManifestSchema(); n != 0 {
		t.Fatalf("%d annotations were added to a file that already carried them", n)
	}
	// And what it carries is what the tables say. Walk the file's schema and
	// compare every id against the table for its path.
	root, ok := f.Schema.(*avro.RecordSchema)
	if !ok {
		t.Fatalf("the file's schema is not a record")
	}
	ids, elems := manifestEntryFieldIDs, manifestEntryElementIDs
	if root.Name() == manifestFileRecord {
		ids, elems = manifestFileFieldIDs, manifestFileElementIDs
	}
	partition := f.partitionFieldIDs()
	checked := 0
	var walk func(s avro.Schema, path string)
	walk = func(s avro.Schema, path string) {
		switch typ := s.(type) {
		case *avro.RecordSchema:
			for _, field := range typ.Fields() {
				p := path + "/" + field.Name()
				got, has := field.Props()[fieldIDProp]
				want, known := ids[p]
				if path == partitionPath {
					want, known = partition[field.Name()], true
				}
				switch {
				case has && !known:
					t.Errorf("%s carries id %v and the specification table does not name it", p, got)
				case has && known:
					if int(toInt(got)) != want {
						t.Errorf("%s carries id %v, the table says %d", p, got, want)
					}
					checked++
				case !has && known:
					t.Errorf("%s is in the table as %d and the file does not carry it", p, want)
				}
				walk(field.Type(), p)
			}
		case *avro.UnionSchema:
			for _, inner := range typ.Types() {
				walk(inner, path)
			}
		case *avro.RefSchema:
			walk(typ.Schema(), path)
		case *avro.ArraySchema:
			p := path + "[]"
			if id, has := typ.Props()[elementIDProp]; has {
				if want, known := elems[p]; !known || int(toInt(id)) != want {
					t.Errorf("%s carries element id %v, the table says %v (known %v)", p, id, want, known)
				} else {
					checked++
				}
			}
			walk(typ.Items(), p)
		}
	}
	walk(root, "")
	if checked == 0 {
		t.Fatal("nothing was compared")
	}
	t.Logf("%s: %d ids agree with the specification table", root.Name(), checked)
}

func toInt(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	case json.Number:
		i, _ := n.Int64()
		return i
	}
	return -1
}

// A format-version 3 table refuses a snapshot whose data files carry no row
// id, and a version 2 manifest has none to carry. The specification's answer
// is inheritance: a data file takes its row id from the manifest that added
// it, so what the copy supplies is one field per manifest of the manifest
// list — a field a version 2 schema does not have at all.
func TestSetManifestRowIDsAddsTheFieldAndTheValues(t *testing.T) {
	const schemaJSON = `{"type":"record","name":"manifest_file","fields":[
	  {"name":"manifest_path","type":"string","field-id":500},
	  {"name":"added_snapshot_id","type":["null","long"],"field-id":503},
	  {"name":"added_rows_count","type":["null","long"],"field-id":512}]}`
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(schemaJSON), &buf, ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"s3://lake/m1.avro", "s3://lake/m2.avro"} {
		if err := enc.Encode(map[string]any{"manifest_path": path,
			"added_snapshot_id": int64(7), "added_rows_count": int64(60)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := ReadAvro(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SetManifestRowIDs(map[string]int64{"s3://lake/m1.avro": 0, "s3://lake/m2.avro": 60}); err != nil {
		t.Fatalf("SetManifestRowIDs: %v", err)
	}
	out, err := f.WriteAvro()
	if err != nil {
		t.Fatal(err)
	}
	written := headerSchemaOf(t, out)
	if !strings.Contains(written, manifestFirstRowIDField) || !strings.Contains(written, `"field-id":520`) {
		t.Fatalf("the copy's schema has no first_row_id: %s", written)
	}
	g, err := ReadAvro(out)
	if err != nil {
		t.Fatalf("the copy does not read back: %v", err)
	}
	want := map[string]int64{"s3://lake/m1.avro": 0, "s3://lake/m2.avro": 60}
	for _, rec := range g.Records {
		entry := rec.(map[string]any)
		path := entry["manifest_path"].(string)
		if got := asInt64(entry[manifestFirstRowIDField]); got != want[path] {
			t.Fatalf("%s has row id %d, want %d", path, got, want[path])
		}
	}
	// Applied twice, it is the same schema and the same values.
	if err := g.SetManifestRowIDs(want); err != nil {
		t.Fatalf("a second pass: %v", err)
	}
	// And a manifest list that is given no ids is not touched at all.
	h, err := ReadAvro(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := h.SetManifestRowIDs(nil); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(headerSchemaOf(t, mustWrite(t, h)), manifestFirstRowIDField) {
		t.Fatal("a manifest list with no row ids was given the field anyway")
	}
}

// Unity Catalog reads referenced_data_file on every delete entry of a
// version 3 table and refuses the commit when it is not there. A data entry
// is left alone.
func TestSetDeleteReferencedFile(t *testing.T) {
	const schemaJSON = `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"data_file","type":{"type":"record","name":"r2","fields":[
	    {"name":"content","type":"int","field-id":134},
	    {"name":"file_path","type":"string","field-id":100}]},"field-id":2}]}`
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(schemaJSON), &buf, ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler))
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range []map[string]any{
		{"status": 1, "data_file": map[string]any{"content": 0, "file_path": "s3://lake/data.parquet"}},
		{"status": 1, "data_file": map[string]any{"content": 2, "file_path": "s3://lake/eq-delete.parquet"}},
	} {
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := ReadAvro(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	if err := f.SetDeleteReferencedFile("abfss://uc@a/ws/tables/t/data/data.parquet"); err != nil {
		t.Fatalf("SetDeleteReferencedFile: %v", err)
	}
	g, err := ReadAvro(mustWrite(t, f))
	if err != nil {
		t.Fatalf("the copy does not read back: %v", err)
	}
	for _, rec := range g.Records {
		df := field(rec, "data_file").(map[string]any)
		ref, _ := df[referencedDataFileField].(string)
		if asInt64(df["content"]) == 0 {
			if ref != "" {
				t.Fatalf("a data entry was given a referenced file: %q", ref)
			}
			continue
		}
		if ref != "abfss://uc@a/ws/tables/t/data/data.parquet" {
			t.Fatalf("the delete entry references %q", ref)
		}
	}
	// A manifest holding no deletes is not given the field at all.
	h, err := ReadAvro(buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	h.Records = h.Records[:1]
	if err := h.SetDeleteReferencedFile("abfss://x"); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(headerSchemaOf(t, mustWrite(t, h)), referencedDataFileField) {
		t.Fatal("a manifest with no deletes was given the field")
	}
}

func mustWrite(t *testing.T, f *AvroFile) []byte {
	t.Helper()
	out, err := f.WriteAvro()
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// The other direction: a version 3 source landing in a target that is still
// at version 2. The fields version 3 added have to leave the schema, not just
// the records — a version 2 manifest that names first_row_id is a version 3
// manifest with a missing value, which is a different statement.
func TestDropRowLineageTakesTheVersion3FieldsOut(t *testing.T) {
	const listJSON = `{"type":"record","name":"manifest_file","fields":[
	  {"name":"manifest_path","type":"string","field-id":500},
	  {"name":"added_rows_count","type":["null","long"],"field-id":512},
	  {"name":"first_row_id","type":["null","long"],"default":null,"field-id":520}]}`
	list := avroOf(t, listJSON,
		map[string]any{"manifest_path": "s3://lake/m1.avro", "added_rows_count": int64(60), "first_row_id": int64(0)},
		map[string]any{"manifest_path": "s3://lake/m2.avro", "added_rows_count": int64(12), "first_row_id": int64(60)})
	f, err := ReadAvro(list)
	if err != nil {
		t.Fatal(err)
	}
	n, err := f.DropRowLineage()
	if err != nil {
		t.Fatalf("DropRowLineage: %v", err)
	}
	if n != 1 {
		t.Fatalf("dropped %d fields from a manifest list, want 1", n)
	}
	out := mustWrite(t, f)
	if strings.Contains(headerSchemaOf(t, out), manifestFirstRowIDField) {
		t.Fatalf("the copy's schema still names first_row_id: %s", headerSchemaOf(t, out))
	}
	g, err := ReadAvro(out)
	if err != nil {
		t.Fatalf("the copy does not read back: %v", err)
	}
	if len(g.Records) != 2 {
		t.Fatalf("the copy holds %d entries, want 2", len(g.Records))
	}
	for _, rec := range g.Records {
		entry := rec.(map[string]any)
		if _, has := entry[manifestFirstRowIDField]; has {
			t.Fatalf("%v still carries a row id", entry["manifest_path"])
		}
		if asInt64(entry["added_rows_count"]) == 0 {
			t.Fatalf("%v lost its row count", entry["manifest_path"])
		}
	}
	// A manifest list that never had the field is already the shape asked
	// for, and comes back untouched.
	h, err := ReadAvro(mustWrite(t, g))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := h.DropRowLineage(); err != nil || n != 0 {
		t.Fatalf("a second pass dropped %d fields (%v), want 0", n, err)
	}
}

// A delete entry's referenced_data_file is what a version 3 catalog demands
// and what a version 2 target has no field for.
func TestDropRowLineageTakesTheDeleteEntrysReferencedFileOut(t *testing.T) {
	const entryJSON = `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"data_file","type":{"type":"record","name":"r2","fields":[
	    {"name":"content","type":"int","field-id":134},
	    {"name":"file_path","type":"string","field-id":100},
	    {"name":"file_format","type":"string","field-id":101},
	    {"name":"referenced_data_file","type":["null","string"],"default":null,"field-id":143}]},"field-id":2}]}`
	body := avroOf(t, entryJSON,
		map[string]any{"status": 1, "data_file": map[string]any{"content": 0,
			"file_path": "s3://lake/data.parquet", "file_format": "PARQUET", "referenced_data_file": nil}},
		map[string]any{"status": 1, "data_file": map[string]any{"content": 2,
			"file_path": "s3://lake/eq-delete.parquet", "file_format": "PARQUET",
			"referenced_data_file": map[string]any{"string": "s3://lake/data.parquet"}}})
	f, err := ReadAvro(body)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := f.DropRowLineage(); err != nil || n != 1 {
		t.Fatalf("dropped %d fields (%v), want 1", n, err)
	}
	out := mustWrite(t, f)
	if strings.Contains(headerSchemaOf(t, out), referencedDataFileField) {
		t.Fatalf("the copy's schema still names referenced_data_file: %s", headerSchemaOf(t, out))
	}
	g, err := ReadAvro(out)
	if err != nil {
		t.Fatalf("the copy does not read back: %v", err)
	}
	for _, df := range g.DataFiles() {
		if df.Path == "" {
			t.Fatal("an entry lost its path")
		}
	}
	if len(g.DataFiles()) != 2 {
		t.Fatalf("the copy holds %d entries, want 2", len(g.DataFiles()))
	}
}

// A deletion vector is the one thing that cannot come down to version 2: it
// is a delete file the older version has no way to describe, and dropping the
// fields that describe it would leave a delete file a version 2 reader takes
// for a parquet one.
func TestDropRowLineageRefusesADeletionVector(t *testing.T) {
	const entryJSON = `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"data_file","type":{"type":"record","name":"r2","fields":[
	    {"name":"content","type":"int","field-id":134},
	    {"name":"file_path","type":"string","field-id":100},
	    {"name":"file_format","type":"string","field-id":101},
	    {"name":"content_offset","type":["null","long"],"default":null,"field-id":144}]},"field-id":2}]}`
	body := avroOf(t, entryJSON,
		map[string]any{"status": 1, "data_file": map[string]any{"content": 1,
			"file_path": "s3://lake/deletes.puffin", "file_format": "PUFFIN",
			"content_offset": map[string]any{"long": int64(4)}}})
	f, err := ReadAvro(body)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.DropRowLineage()
	if err == nil {
		t.Fatal("a deletion vector was quietly written at version 2")
	}
	if !strings.Contains(err.Error(), "deletes.puffin") || !strings.Contains(err.Error(), "deletion vector") {
		t.Fatalf("the refusal does not say which file or why: %v", err)
	}
}

// The metadata document a target that keeps its version is given: the number
// lowered, and everything only the higher version defines gone with it.
func TestAtFormatVersionLowersTheDocumentAndItsVersion3Fields(t *testing.T) {
	const doc = `{"format-version":3,"table-uuid":"u","location":"gs://l/t","current-snapshot-id":2,
	  "current-schema-id":0,"next-row-id":600,"schemas":[{"schema-id":0,"fields":[]}],
	  "snapshots":[{"snapshot-id":1,"sequence-number":1,"timestamp-ms":10,"manifest-list":"gs://l/t/metadata/s1.avro",
	    "first-row-id":0,"added-rows":60,"summary":{"operation":"append"}},
	   {"snapshot-id":2,"sequence-number":2,"timestamp-ms":20,"manifest-list":"gs://l/t/metadata/s2.avro",
	    "first-row-id":60,"added-rows":12,"summary":{"operation":"append"}}]}`
	out, err := AtFormatVersion([]byte(doc), 2)
	if err != nil {
		t.Fatal(err)
	}
	m, err := ParseMetadata(out)
	if err != nil {
		t.Fatalf("the lowered document does not parse: %v", err)
	}
	if m.FormatVersion != 2 {
		t.Fatalf("the document says version %d", m.FormatVersion)
	}
	if m.NextRowID != nil {
		t.Fatalf("a version 2 document carries next-row-id %d", *m.NextRowID)
	}
	for _, key := range []string{"next-row-id", "row-lineage", "first-row-id", "added-rows"} {
		if strings.Contains(string(out), key) {
			t.Fatalf("the lowered document still names %s: %s", key, out)
		}
	}
	// Nothing else moved: the snapshots, their manifest lists and the
	// current snapshot are the ones the source had.
	if len(m.Snapshots) != 2 || m.CurrentSnapshotID != 2 {
		t.Fatalf("the lowered document holds %d snapshots, current %d", len(m.Snapshots), m.CurrentSnapshotID)
	}
	if got, _ := m.Snapshot(2); got.ManifestList != "gs://l/t/metadata/s2.avro" || got.SequenceNumber != 2 {
		t.Fatalf("snapshot 2 came back as %+v", got)
	}
	// A document already at or below the version asked for is not rewritten.
	same, err := AtFormatVersion(out, 2)
	if err != nil {
		t.Fatal(err)
	}
	if string(same) != string(out) {
		t.Fatal("a document already at version 2 was rewritten anyway")
	}
	if _, err := AtFormatVersion([]byte(doc), 3); err != nil {
		t.Fatal(err)
	}
}

// avroOf writes a container file of the given schema and records.
func avroOf(t *testing.T, schemaJSON string, records ...map[string]any) []byte {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(schemaJSON), &buf, ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler))
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range records {
		if err := enc.Encode(rec); err != nil {
			t.Fatal(err)
		}
	}
	if err := enc.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}
