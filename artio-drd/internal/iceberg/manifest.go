package iceberg

import (
	"bytes"
	"fmt"
	"io"
	"strings"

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
func (f *AvroFile) WriteAvro() ([]byte, error) {
	var out bytes.Buffer
	opts := []ocf.EncoderFunc{ocf.WithMetadata(f.Metadata)}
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
