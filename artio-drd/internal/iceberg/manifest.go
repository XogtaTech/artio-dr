package iceberg

import (
	"bytes"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/hamba/avro/v2"
	"github.com/hamba/avro/v2/ocf"
)

// ManifestFile is one entry of a manifest list: a manifest and the snapshot
// that added it.
type ManifestFile struct {
	Path            string
	AddedSnapshotID int64
	Content         int // 0 data, 1 deletes
}

// DataFile is one entry of a manifest: a data (or delete) file and whether
// the manifest adds, keeps or removes it.
type DataFile struct {
	Path   string
	Status int // 0 existing, 1 added, 2 deleted
	Size   int64
}

// AvroFile is a decoded Avro container: its schema, its metadata, its
// records as the generic values the codec produces, and the codec used.
type AvroFile struct {
	Schema   avro.Schema
	Metadata map[string][]byte
	Codec    string
	Records  []any
}

// ReadAvro decodes a whole container file.
func ReadAvro(body []byte) (*AvroFile, error) {
	dec, err := ocf.NewDecoder(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("iceberg: avro: %w", err)
	}
	f := &AvroFile{Schema: dec.Schema(), Metadata: map[string][]byte{}, Codec: "null"}
	for k, v := range dec.Metadata() {
		if k == "avro.codec" {
			f.Codec = string(v)
			continue
		}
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
	if err := dec.Error(); err != nil && err != io.EOF {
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
// a location prefix.
func (f *AvroFile) RewriteStrings(r Rewrites) {
	for i, rec := range f.Records {
		f.Records[i] = rewriteValue(rec, r)
	}
}

func rewriteValue(v any, r Rewrites) any {
	switch t := v.(type) {
	case string:
		return r.Apply(t)
	case map[string]any:
		for k, inner := range t {
			t[k] = rewriteValue(inner, r)
		}
		return t
	case []any:
		for i, inner := range t {
			t[i] = rewriteValue(inner, r)
		}
		return t
	}
	return v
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
			Path:   path,
			Status: int(asInt64(field(rec, "status"))),
			Size:   asInt64(field(df, "file_size_in_bytes")),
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
