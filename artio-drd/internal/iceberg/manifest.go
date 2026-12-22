package iceberg

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/xogtatech/avro/v2"
	"github.com/xogtatech/avro/v2/ocf"

	"github.com/xogtatech/avroguard"
)

// ManifestFile is one entry of a manifest list: a manifest and the snapshot
// that added it.
type ManifestFile struct {
	Path            string
	AddedSnapshotID int64
	Content         int // 0 data, 1 deletes
	// AddedRows is how many rows this manifest's added entries hold, which
	// is the width of the row-id range a version 3 table gives it.
	AddedRows int64
}

// DataFile is one entry of a manifest: a data (or delete) file and whether
// the manifest adds, keeps or removes it.
type DataFile struct {
	Path   string
	Status int // 0 existing, 1 added, 2 deleted
	Size   int64
	// Content is what the file holds: 0 data, 1 position deletes,
	// 2 equality deletes. A delete file's columns are not always the
	// table's, so what names them is not always the table's schema.
	Content int
}

// Reserved field ids, fixed by the Iceberg specification, for the columns of
// a position delete file. They are the only names such a file has, and they
// are not the table's.
const (
	DeleteFilePathFieldID = 2147483546 // file_path
	DeletePosFieldID      = 2147483545 // pos
	DeleteRowFieldID      = 2147483544 // row
)

// PositionDeleteFieldIDs is the id every column of a position delete file
// carries. Nothing in the demo's lake writes one — its dimension closes rows
// with equality deletes, whose columns are the table's own — so this is the
// specification's answer rather than a measured one.
func PositionDeleteFieldIDs() map[string]int {
	return map[string]int{
		"file_path": DeleteFilePathFieldID,
		"pos":       DeletePosFieldID,
		"row":       DeleteRowFieldID,
	}
}

// AvroFile is a decoded Avro container: its schema, its metadata, its
// records as the generic values the codec produces, and the codec used.
type AvroFile struct {
	Schema   avro.Schema
	Metadata map[string][]byte
	Codec    string
	Records  []any
}

// ManifestLimits bounds what one manifest or manifest list may make ReadAvro
// do. The file comes from the source store, which the replicator reads but
// does not control, and ReadAvro keeps every record in memory.
//
// The hamba/avro import resolves to the XogtaTech fork
// (github.com/xogtatech/avro/v2 v2.31.0-artio.2, a replace in go.mod), which
// fixes GO-2026-5046 (CPU exhaustion), GO-2026-5047 (integer overflow) and
// GO-2026-5048 (unbounded map allocation). Its container reader still
// allocates whatever block size a file declares, so it is not used here:
// avroguard parses the container and walks every datum against the schema
// within these bounds, and only a block that passes is decoded by hamba.
//
// Iceberg writers target 8 MiB manifests (commit.manifest.target-size-bytes);
// 128 MiB, stored or decompressed, is sixteen times that. A single value (a
// path, a bound, key metadata) is capped at 16 MiB, a header (which carries
// the table schema and partition spec) at 32 MiB.
var ManifestLimits = avroguard.Limits{
	MaxValueBytes:  16 << 20,
	MaxHeaderBytes: 32 << 20,
	MaxBlockBytes:  64 << 20,
	MaxTotalBytes:  128 << 20,
}

// maxManifestBytes bounds the stored file handed to ReadAvro.
const maxManifestBytes = 128 << 20

// ReadAvro decodes a whole container file.
func ReadAvro(body []byte) (*AvroFile, error) {
	if len(body) > maxManifestBytes {
		return nil, fmt.Errorf("iceberg: avro: %d bytes, larger than the %d a manifest may be", len(body), maxManifestBytes)
	}
	dec, err := avroguard.NewDecoder(bytes.NewReader(body), ManifestLimits)
	if err != nil {
		return nil, fmt.Errorf("iceberg: avro: %w", err)
	}
	defer dec.Close()
	f := &AvroFile{Schema: dec.Schema(), Metadata: map[string][]byte{}, Codec: dec.Codec()}
	for k, v := range dec.Metadata() {
		if strings.HasPrefix(k, "avro.") {
			continue
		}
		f.Metadata[k] = v
	}
	for dec.HasNext() {
		var rec any
		if err := dec.Decode(&rec); err != nil {
			return nil, fmt.Errorf("iceberg: avro: %w", err)
		}
		f.Records = append(f.Records, rec)
	}
	if err := dec.Error(); err != nil {
		return nil, fmt.Errorf("iceberg: avro: %w", err)
	}
	return f, nil
}

// WriteAvro encodes a container file back, same schema, same metadata,
// same codec.
//
// The schema is written in full rather than in Avro's canonical form. The
// canonical form drops everything the specification does not name — and an
// Iceberg manifest is written almost entirely in those extras: field-id on
// every field, and logicalType "map" on the arrays of key/value records that
// carry column_sizes, value_counts and the bounds. A reader that trusts the
// canonical form sees a plain array where the table says map<int,long> and
// refuses the manifest ("Not a list type: map<int, long>"), which is what
// Databricks does with one. The values are encoded identically either way;
// only the header's description of them differs.
func (f *AvroFile) WriteAvro() ([]byte, error) {
	var out bytes.Buffer
	opts := []ocf.EncoderFunc{ocf.WithMetadata(f.Metadata), ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler)}
	switch f.Codec {
	case "", "null":
	case "deflate":
		opts = append(opts, ocf.WithCodec(ocf.Deflate))
	case "snappy":
		opts = append(opts, ocf.WithCodec(ocf.Snappy))
	case "zstandard":
		opts = append(opts, ocf.WithCodec(ocf.ZStandard))
	default:
		return nil, fmt.Errorf("iceberg: avro codec %q is not one this writer knows", f.Codec)
	}
	enc, err := ocf.NewEncoderWithSchema(f.Schema, &out, opts...)
	if err != nil {
		return nil, fmt.Errorf("iceberg: avro: %w", err)
	}
	for _, rec := range f.Records {
		if err := enc.Encode(rec); err != nil {
			return nil, fmt.Errorf("iceberg: avro: %w", err)
		}
	}
	if err := enc.Close(); err != nil {
		return nil, fmt.Errorf("iceberg: avro: %w", err)
	}
	return out.Bytes(), nil
}

// RewriteStrings applies the rewrite to every string anywhere in the
// records — paths are strings, and nothing else in a manifest begins with
// a location prefix. An owned location that is unsafe is an error, and the
// records are then not to be written.
func (f *AvroFile) RewriteStrings(r Rewrites) error {
	rules := r.ordered()
	for i, rec := range f.Records {
		v, err := rewriteValue(rec, rules)
		if err != nil {
			return err
		}
		f.Records[i] = v
	}
	return nil
}

func rewriteValue(v any, r Rewrites) (any, error) {
	switch t := v.(type) {
	case string:
		out, _, err := r.apply(t)
		return out, err
	case map[string]any:
		for k, inner := range t {
			rewritten, err := rewriteValue(inner, r)
			if err != nil {
				return nil, err
			}
			t[k] = rewritten
		}
		return t, nil
	case []any:
		for i, inner := range t {
			rewritten, err := rewriteValue(inner, r)
			if err != nil {
				return nil, err
			}
			t[i] = rewritten
		}
		return t, nil
	}
	return v, nil
}

func field(rec any, name string) any {
	m, ok := rec.(map[string]any)
	if !ok {
		return nil
	}
	return m[name]
}

func asInt64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case int32:
		return int64(t)
	case float64:
		return int64(t)
	}
	return 0
}

// ManifestFiles reads the entries of a manifest list.
func (f *AvroFile) ManifestFiles() []ManifestFile {
	out := make([]ManifestFile, 0, len(f.Records))
	for _, rec := range f.Records {
		path, _ := field(rec, "manifest_path").(string)
		out = append(out, ManifestFile{
			Path:            path,
			AddedSnapshotID: asInt64(field(rec, "added_snapshot_id")),
			Content:         int(asInt64(field(rec, "content"))),
			AddedRows:       asInt64(field(rec, "added_rows_count")),
		})
	}
	return out
}

// DataFiles reads the entries of a manifest.
func (f *AvroFile) DataFiles() []DataFile {
	out := make([]DataFile, 0, len(f.Records))
	for _, rec := range f.Records {
		df := field(rec, "data_file")
		path, _ := field(df, "file_path").(string)
		out = append(out, DataFile{
			Path:    path,
			Status:  int(asInt64(field(rec, "status"))),
			Size:    asInt64(field(df, "file_size_in_bytes")),
			Content: int(asInt64(field(df, "content"))),
		})
	}
	return out
}

// SetDataFileSizes corrects file_size_in_bytes for the entries whose
// file_path is a key of sizes, which is what a copy that did not leave the
// file the length it found it obliges: an Iceberg reader opens a data file at
// the length the manifest gives it, and a Parquet footer is found by seeking
// back from the end.
//
// Keyed by the source's paths, so it is applied before the locations are
// rewritten.
func (f *AvroFile) SetDataFileSizes(sizes map[string]int64) {
	if len(sizes) == 0 {
		return
	}
	for _, rec := range f.Records {
		df, ok := field(rec, "data_file").(map[string]any)
		if !ok {
			continue
		}
		path, _ := df["file_path"].(string)
		if size, ok := sizes[path]; ok {
			df["file_size_in_bytes"] = size
		}
	}
}

// RepairStringBounds makes every string column's lower and upper bound in a
// manifest valid UTF-8 again, and reports how many it had to touch.
//
// The default metrics mode truncates a string bound to sixteen — and a writer
// that truncates to sixteen *bytes* rather than sixteen code points leaves a
// bound ending in half a character. Every Go reader tolerates it. A Java one
// does not: Databricks reads a string bound as UTF-8 and refuses the whole
// commit with "Could not process table operation. [ErrorCode: 2012]", naming
// nothing. The files are already written and the manifest is already in the
// source lake, so the copy is the only place left to put it right.
//
// A lower bound is cut back to its last whole character, which is still a
// lower bound: every value that started with the original starts with the
// shorter prefix too. An upper bound cannot simply be cut — a shorter prefix
// is smaller, not larger — so it is cut and then the last character it can
// carry is raised by one, which is what Iceberg's own truncation does. When
// there is nothing left to raise the bound is dropped, and a reader that has
// no upper bound reads the file rather than skipping it.
//
// stringColumns is which field ids hold strings; a date's four little-endian
// bytes are not UTF-8 either and are none of this function's business.
func (f *AvroFile) RepairStringBounds(stringColumns map[int]bool) int {
	if len(stringColumns) == 0 {
		return 0
	}
	repaired := 0
	for _, rec := range f.Records {
		df, ok := field(rec, "data_file").(map[string]any)
		if !ok {
			continue
		}
		for _, which := range []string{"lower_bounds", "upper_bounds"} {
			union, ok := df[which].(map[string]any)
			if !ok {
				continue
			}
			for key, held := range union {
				entries, ok := held.([]any)
				if !ok {
					continue
				}
				kept := make([]any, 0, len(entries))
				for _, e := range entries {
					entry, ok := e.(map[string]any)
					if !ok {
						kept = append(kept, e)
						continue
					}
					value, isBytes := entry["value"].([]byte)
					if !isBytes || !stringColumns[int(asInt64(entry["key"]))] || utf8.Valid(value) {
						kept = append(kept, e)
						continue
					}
					repaired++
					if which == "lower_bounds" {
						entry["value"] = validPrefix(value)
						kept = append(kept, e)
						continue
					}
					if raised, ok := raisedPrefix(value); ok {
						entry["value"] = raised
						kept = append(kept, e)
					}
				}
				union[key] = kept
			}
		}
	}
	return repaired
}

// validPrefix is the longest prefix of b that is whole UTF-8.
func validPrefix(b []byte) []byte {
	for n := len(b); n > 0; n-- {
		if utf8.Valid(b[:n]) {
			return b[:n]
		}
	}
	return []byte{}
}

// raisedPrefix is the shortest string that is still above everything the
// truncated bound was above: the valid prefix with its last raisable
// character raised by one. It answers false when there is none — an empty
// prefix, or one whose every character is already the highest there is.
func raisedPrefix(b []byte) ([]byte, bool) {
	runes := []rune(string(validPrefix(b)))
	for i := len(runes) - 1; i >= 0; i-- {
		if runes[i] >= utf8.MaxRune {
			continue // no room to raise this one; drop it and try the one before
		}
		next := runes[i] + 1
		// Surrogates are not characters; the next real code point is past them.
		if next >= 0xD800 && next <= 0xDFFF {
			next = 0xE000
		}
		out := append([]rune{}, runes[:i]...)
		return []byte(string(append(out, next))), true
	}
	return nil, false
}

// mapLogicalType is what marks an Iceberg map that is written as an array of
// key/value records, which is how a map whose keys are not strings has to be
// written in Avro.
const mapLogicalType = "map"

const (
	fieldIDProp     = "field-id"
	elementIDProp   = "element-id"
	logicalTypeProp = "logicalType"
)

// A manifest's schema is not the writer's to choose: the Iceberg
// specification fixes it, field by field, and half of what it fixes lives in
// the properties Avro's canonical form is defined to drop — the id of every
// field, the id of a list's element, and the logical type that says an array
// of key/value records is a map. A writer that wrote the schema in that form
// leaves a manifest that every Go reader tolerates and that Iceberg on the JVM
// refuses: "Not a list type: map<int, long>", and the commit that names it is
// refused whole.
//
// The demo's own lake holds both kinds, in the same table — manifests written
// before a change of writer carry everything, later ones carry none of it —
// which is why a replica can commit its first snapshots and then stop.
//
// These are the specification's ids, by the path of the field they belong to.
// They are not remembered from the specification but checked against it: the
// tests read a manifest and a manifest list that a writer wrote in full and
// assert that what would be restored is exactly what those files carry.
var manifestEntryFieldIDs = map[string]int{
	"/status":                              0,
	"/snapshot_id":                         1,
	"/sequence_number":                     3,
	"/file_sequence_number":                4,
	"/data_file":                           2,
	"/data_file/content":                   134,
	"/data_file/file_path":                 100,
	"/data_file/file_format":               101,
	"/data_file/partition":                 102,
	"/data_file/record_count":              103,
	"/data_file/file_size_in_bytes":        104,
	"/data_file/block_size_in_bytes":       105,
	"/data_file/column_sizes":              108,
	"/data_file/column_sizes[]/key":        117,
	"/data_file/column_sizes[]/value":      118,
	"/data_file/value_counts":              109,
	"/data_file/value_counts[]/key":        119,
	"/data_file/value_counts[]/value":      120,
	"/data_file/null_value_counts":         110,
	"/data_file/null_value_counts[]/key":   121,
	"/data_file/null_value_counts[]/value": 122,
	"/data_file/nan_value_counts":          137,
	"/data_file/nan_value_counts[]/key":    138,
	"/data_file/nan_value_counts[]/value":  139,
	"/data_file/distinct_counts":           111,
	"/data_file/distinct_counts[]/key":     123,
	"/data_file/distinct_counts[]/value":   124,
	"/data_file/lower_bounds":              125,
	"/data_file/lower_bounds[]/key":        126,
	"/data_file/lower_bounds[]/value":      127,
	"/data_file/upper_bounds":              128,
	"/data_file/upper_bounds[]/key":        129,
	"/data_file/upper_bounds[]/value":      130,
	"/data_file/key_metadata":              131,
	"/data_file/split_offsets":             132,
	"/data_file/equality_ids":              135,
	"/data_file/sort_order_id":             140,
	"/data_file/first_row_id":              142,
	"/data_file/referenced_data_file":      143,
	"/data_file/content_offset":            144,
	"/data_file/content_size_in_bytes":     145,
}

// manifestEntryElementIDs is the same for the lists that are lists rather
// than maps.
var manifestEntryElementIDs = map[string]int{
	"/data_file/split_offsets[]": 133,
	"/data_file/equality_ids[]":  136,
}

// manifestFileFieldIDs is a manifest list's, whose entries describe manifests.
var manifestFileFieldIDs = map[string]int{
	"/manifest_path":              500,
	"/manifest_length":            501,
	"/partition_spec_id":          502,
	"/content":                    517,
	"/sequence_number":            515,
	"/min_sequence_number":        516,
	"/added_snapshot_id":          503,
	"/added_files_count":          504,
	"/existing_files_count":       505,
	"/deleted_files_count":        506,
	"/added_rows_count":           512,
	"/existing_rows_count":        513,
	"/deleted_rows_count":         514,
	"/partitions":                 507,
	"/partitions[]/contains_null": 509,
	"/partitions[]/contains_nan":  518,
	"/partitions[]/lower_bound":   510,
	"/partitions[]/upper_bound":   511,
	"/key_metadata":               519,
	"/first_row_id":               520,
}

var manifestFileElementIDs = map[string]int{"/partitions[]": 508}

// manifestEntryRecord and manifestFileRecord are what the two files call
// their top-level record, which is how one is told from the other.
const (
	manifestEntryRecord = "manifest_entry"
	manifestFileRecord  = "manifest_file"
)

// partitionPath is where a data file's partition values sit, and the one
// place whose ids the specification does not fix: they are the table's own,
// from the partition spec, which the manifest carries in its metadata.
const partitionPath = "/data_file/partition"

// RepairManifestSchema puts back what Avro's canonical form drops from an
// Iceberg manifest — the field ids, the element ids and the map logical types
// the specification fixes — and answers how many annotations it had to add.
//
// It is applied to what is written, never to what was read, and it only ever
// adds: a manifest that already says these things is left exactly as it was,
// so every target that was already given well-formed manifests goes on
// getting the bytes it always got.
func (f *AvroFile) RepairManifestSchema() int {
	root, ok := f.Schema.(*avro.RecordSchema)
	if !ok {
		return 0
	}
	ids, elems := map[string]int{}, map[string]int{}
	switch root.Name() {
	case manifestEntryRecord:
		ids, elems = manifestEntryFieldIDs, manifestEntryElementIDs
	case manifestFileRecord:
		ids, elems = manifestFileFieldIDs, manifestFileElementIDs
	}
	r := &schemaRepair{ids: ids, elems: elems, partition: f.partitionFieldIDs(), seen: map[avro.Schema]bool{}}
	r.walk(root, "")
	return r.added
}

// partitionFieldIDs is the id the table gives each of its partition columns,
// read from the spec the manifest carries in its own metadata.
func (f *AvroFile) partitionFieldIDs() map[string]int {
	raw, ok := f.Metadata["partition-spec"]
	if !ok {
		return nil
	}
	var fields []struct {
		FieldID int    `json:"field-id"`
		Name    string `json:"name"`
	}
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil
	}
	out := make(map[string]int, len(fields))
	for _, field := range fields {
		out[field.Name] = field.FieldID
	}
	return out
}

type schemaRepair struct {
	ids       map[string]int
	elems     map[string]int
	partition map[string]int
	seen      map[avro.Schema]bool
	added     int
}

func (r *schemaRepair) walk(s avro.Schema, path string) {
	if s == nil {
		return
	}
	switch t := s.(type) {
	case *avro.RecordSchema:
		if r.seen[s] {
			return
		}
		r.seen[s] = true
		for _, field := range t.Fields() {
			p := path + "/" + field.Name()
			r.setProp(field.Props(), fieldIDProp, r.idFor(path, field.Name(), p))
			r.walk(field.Type(), p)
		}
	case *avro.UnionSchema:
		for _, inner := range t.Types() {
			r.walk(inner, path)
		}
	case *avro.RefSchema:
		r.walk(t.Schema(), path)
	case *avro.MapSchema:
		r.walk(t.Values(), path)
	case *avro.ArraySchema:
		p := path + "[]"
		if isKeyValueRecord(t.Items()) {
			r.setProp(t.Props(), logicalTypeProp, mapLogicalType)
		} else if id, ok := r.elems[p]; ok {
			r.setProp(t.Props(), elementIDProp, id)
		}
		r.walk(t.Items(), p)
	}
}

// idFor is the id the specification gives a field, or the table's own when
// the field is a partition value.
func (r *schemaRepair) idFor(parent, name, path string) any {
	if parent == partitionPath {
		if id, ok := r.partition[name]; ok {
			return id
		}
		return nil
	}
	if id, ok := r.ids[path]; ok {
		return id
	}
	return nil
}

// setProp adds a property that is not there. One already written is the
// writer's own statement and is left alone.
func (r *schemaRepair) setProp(props map[string]any, key string, value any) {
	if value == nil || props == nil {
		return
	}
	if _, has := props[key]; has {
		return
	}
	props[key] = value
	r.added++
}

// isKeyValueRecord reports whether a schema is the record Iceberg writes one
// entry of a non-string-keyed map as.
func isKeyValueRecord(s avro.Schema) bool {
	rec, ok := s.(*avro.RecordSchema)
	if !ok {
		ref, isRef := s.(*avro.RefSchema)
		if !isRef {
			return false
		}
		rec, ok = ref.Schema().(*avro.RecordSchema)
		if !ok {
			return false
		}
	}
	fields := rec.Fields()
	return len(fields) == 2 && fields[0].Name() == "key" && fields[1].Name() == "value"
}

// Row lineage, which format version 3 gives every row and version 2 has
// never had.
//
// A v3 table refuses a snapshot whose data files carry no first_row_id
// ("Iceberg tables in V3 and above must have firstRowId in data files"), and
// a replica of a v2 table is exactly that: its manifests were written before
// row lineage existed. The specification's own answer is inheritance — a data
// file whose first_row_id is null takes it from the manifest that added it —
// so what the copy has to supply is one field per manifest in the manifest
// list, not one per data file.
const (
	manifestFirstRowIDField   = "first_row_id" // manifest_file, id 520
	manifestFirstRowIDFieldID = 520
	referencedDataFileField   = "referenced_data_file" // data_file, id 143
	referencedDataFileFieldID = 143
	// The rest of what version 3 added to a manifest entry: a data file's
	// own row-id range, and the byte range of a deletion vector inside the
	// puffin file that holds it.
	dataFileFirstRowIDField = "first_row_id"          // data_file, id 142
	contentOffsetField      = "content_offset"        // data_file, id 144
	contentSizeField        = "content_size_in_bytes" // data_file, id 145
)

// dataFileV3Fields are the fields format version 3 added to a manifest's
// data_file record. None of them exists in a version 2 manifest.
var dataFileV3Fields = []string{dataFileFirstRowIDField, referencedDataFileField, contentOffsetField, contentSizeField}

// DropRowLineage takes the version 3 fields back out of a manifest list or a
// manifest, and answers how many it took out.
//
// The mirror of SetManifestRowIDs and SetDeleteReferencedFile, for the
// direction those two do not serve: a version 3 source landing in a target
// that is still at version 2. Its manifest lists carry first_row_id on every
// entry and its delete entries carry referenced_data_file, and a version 2
// table neither wants them nor knows what they mean. They are dropped from
// the schema rather than nulled, so what is written is a version 2 manifest
// and not a version 3 one with its values missing.
//
// Nothing here loses content the replica needs. Row ids are version 3's own
// numbering of rows; at version 2 rows are not numbered at all, so there is
// nothing for the number to be wrong about. referenced_data_file is what a
// version 3 catalog demands of a delete file and what a version 2 reader
// applies deletes without.
//
// A deletion vector is the one thing that cannot come down: it is a delete
// file version 2 has no way to describe — puffin-encoded, and found by a byte
// range inside that file, both of which live in the fields being dropped. One
// is refused rather than written as a delete file a version 2 reader would
// take for a parquet one and misread.
func (f *AvroFile) DropRowLineage() (int, error) {
	for _, rec := range f.Records {
		entry, ok := rec.(map[string]any)
		if !ok {
			continue
		}
		delete(entry, manifestFirstRowIDField)
		df, ok := field(rec, "data_file").(map[string]any)
		if !ok {
			continue
		}
		if err := refuseDeletionVector(df); err != nil {
			return 0, err
		}
		for _, name := range dataFileV3Fields {
			delete(df, name)
		}
	}
	dropped, err := f.removeFields("", manifestFirstRowIDField)
	if err != nil {
		return 0, err
	}
	n, err := f.removeFields("data_file", dataFileV3Fields...)
	if err != nil {
		return 0, err
	}
	return dropped + n, nil
}

// refuseDeletionVector answers what a manifest entry holding one cannot be
// written as at version 2, and nothing for every other entry.
func refuseDeletionVector(df map[string]any) error {
	format, _ := df["file_format"].(string)
	offset := unionValue(df[contentOffsetField]) != nil
	if !strings.EqualFold(format, "puffin") && !offset {
		return nil
	}
	path, _ := df["file_path"].(string)
	return fmt.Errorf("iceberg: %s is a deletion vector, which format version 2 cannot describe", path)
}

// unionValue is the value inside an Avro union as the decoder hands it over —
// a nullable long arrives as map[string]any{"long": 3} — or nil for a null.
func unionValue(v any) any {
	if m, ok := v.(map[string]any); ok {
		for _, inner := range m {
			return inner
		}
		return nil
	}
	return v
}

// SetManifestRowIDs gives each entry of a manifest list the row id its
// manifest's rows begin at, adding the field when the source's schema — being
// a version 2 schema — does not have it.
//
// rowIDs is keyed by the manifest paths as the source wrote them, which is
// what the records still hold when this is applied.
func (f *AvroFile) SetManifestRowIDs(rowIDs map[string]int64) error {
	if len(rowIDs) == 0 {
		return nil
	}
	if err := f.addField("", map[string]any{
		"name": manifestFirstRowIDField, "type": []any{"null", "long"},
		"default": nil, fieldIDProp: manifestFirstRowIDFieldID}); err != nil {
		return err
	}
	for _, rec := range f.Records {
		entry, ok := rec.(map[string]any)
		if !ok {
			continue
		}
		path, _ := entry["manifest_path"].(string)
		if id, known := rowIDs[path]; known {
			entry[manifestFirstRowIDField] = id
		} else if _, has := entry[manifestFirstRowIDField]; !has {
			entry[manifestFirstRowIDField] = nil
		}
	}
	return nil
}

// SetDeleteReferencedFile names, on every delete entry of a manifest, a data
// file the deletes apply to.
//
// Unity Catalog reads that field on any delete file in a version 3 table and
// refuses the commit when it is absent ("Can not create a Path from a null
// string"). For a position delete it is the file the positions are in. For an
// equality delete — which matches by value and belongs to no single file —
// there is no such file, and what is written here is one of the snapshot's
// own; measured against Databricks, the deletes are applied to every data
// file regardless of what it says, but the specification's meaning of the
// field is narrower than that and this is the one place a replica states
// something it cannot know.
func (f *AvroFile) SetDeleteReferencedFile(dataFile string) error {
	if dataFile == "" {
		return nil
	}
	deletes := false
	for _, rec := range f.Records {
		if df, ok := field(rec, "data_file").(map[string]any); ok && asInt64(df["content"]) != 0 {
			deletes = true
			break
		}
	}
	if !deletes {
		return nil
	}
	if err := f.addField("data_file", map[string]any{
		"name": referencedDataFileField, "type": []any{"null", "string"},
		"default": nil, fieldIDProp: referencedDataFileFieldID}); err != nil {
		return err
	}
	for _, rec := range f.Records {
		df, ok := field(rec, "data_file").(map[string]any)
		if !ok {
			continue
		}
		if asInt64(df["content"]) == 0 {
			if _, has := df[referencedDataFileField]; !has {
				df[referencedDataFileField] = nil
			}
			continue
		}
		if existing, _ := df[referencedDataFileField].(string); existing == "" {
			df[referencedDataFileField] = dataFile
		}
	}
	return nil
}

// addField adds one field to a record of the file's schema — the root record
// when path is empty, or the record held by the named field of the root — and
// leaves the schema alone when it is already there.
//
// Done through the schema's own JSON rather than by building one: that is the
// form the schema is written in, it keeps every annotation the specification
// fixes, and it needs no agreement with whatever the source's writer chose to
// spell. The re-parse is given a cache of its own, so a record name this
// process has seen in another file cannot be resolved to that file's schema.
func (f *AvroFile) addField(path string, field map[string]any) error {
	root, record, err := f.schemaRecord(path)
	if err != nil {
		return err
	}
	fields, _ := record["fields"].([]any)
	for _, existing := range fields {
		if m, ok := existing.(map[string]any); ok && m["name"] == field["name"] {
			return nil
		}
	}
	record["fields"] = append(fields, map[string]any(field))
	return f.setSchema(root)
}

// removeFields takes named fields out of a record of the file's schema — the
// root record when path is empty, or the record held by the named field of
// the root — and answers how many were there to take out. A record the schema
// does not have is not an error: a manifest that never carried the field is
// already in the shape being asked for.
func (f *AvroFile) removeFields(path string, names ...string) (int, error) {
	root, record, err := f.schemaRecord(path)
	if err != nil {
		if path != "" && errors.Is(err, errNoSuchRecord) {
			return 0, nil
		}
		return 0, err
	}
	fields, _ := record["fields"].([]any)
	kept := make([]any, 0, len(fields))
	removed := 0
	for _, existing := range fields {
		m, ok := existing.(map[string]any)
		if ok {
			named := false
			for _, name := range names {
				named = named || m["name"] == name
			}
			if named {
				removed++
				continue
			}
		}
		kept = append(kept, existing)
	}
	if removed == 0 {
		return 0, nil
	}
	record["fields"] = kept
	if err := f.setSchema(root); err != nil {
		return 0, err
	}
	return removed, nil
}

// errNoSuchRecord is a path naming a record the schema does not hold.
var errNoSuchRecord = errors.New("iceberg: avro schema has no such record")

// schemaRecord is the file's schema as the JSON it is written in, and the
// record inside it the caller means.
func (f *AvroFile) schemaRecord(path string) (root, record map[string]any, err error) {
	doc, err := json.Marshal(f.Schema)
	if err != nil {
		return nil, nil, fmt.Errorf("iceberg: avro schema: %w", err)
	}
	if err := json.Unmarshal(doc, &root); err != nil {
		return nil, nil, fmt.Errorf("iceberg: avro schema: %w", err)
	}
	if path == "" {
		return root, root, nil
	}
	found, ok := recordOfField(root, path)
	if !ok {
		return nil, nil, fmt.Errorf("%w: %q", errNoSuchRecord, path)
	}
	return root, found, nil
}

// setSchema parses an edited schema document back onto the file. The re-parse
// is given a cache of its own, so a record name this process has seen in
// another file cannot be resolved to that file's schema.
func (f *AvroFile) setSchema(root map[string]any) error {
	edited, err := json.Marshal(root)
	if err != nil {
		return fmt.Errorf("iceberg: avro schema: %w", err)
	}
	schema, err := avro.ParseBytesWithCache(edited, "", &avro.SchemaCache{})
	if err != nil {
		return fmt.Errorf("iceberg: avro schema: %w", err)
	}
	f.Schema = schema
	return nil
}

// recordOfField finds the record a named field of the root record holds,
// through the union a nullable field is written as.
func recordOfField(root map[string]any, name string) (map[string]any, bool) {
	fields, _ := root["fields"].([]any)
	for _, raw := range fields {
		f, ok := raw.(map[string]any)
		if !ok || f["name"] != name {
			continue
		}
		return recordOfType(f["type"])
	}
	return nil, false
}

func recordOfType(typ any) (map[string]any, bool) {
	switch t := typ.(type) {
	case map[string]any:
		if t["type"] == "record" {
			return t, true
		}
	case []any:
		for _, inner := range t {
			if rec, ok := recordOfType(inner); ok {
				return rec, true
			}
		}
	}
	return nil, false
}
