package iceberg

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/xogtatech/avro/v2"
	"github.com/xogtatech/avro/v2/ocf"
)

// The pentest of 2026-12-21 (E-4), applied to Iceberg: a location a rewrite
// owns must not be steerable outside the target by the text after the prefix,
// and a location it does not own must not be rewritten at all. The vectors
// are the metastore rewrite's (hmsstream/location_traversal_test.go), so both
// rewrites keep the same rules.

var unsafeIcebergSuffixes = []string{
	"/../../etc",
	"/t/../../../etc/passwd",
	"/..",
	"/./t",
	"/t//x",
	"/%2e%2e/%2e%2e/etc",
	"/%2E%2E/x",
	"/%2e%2e%2f%2e%2e%2fetc",
	"/t%2f..%2f..%2fetc",
	"/%252e%252e/%252e%252e/etc",
	"/%25%32%65%25%32%65/x",
	`/\u002e\u002e/\u002e\u002e/etc`,
	`/t\/..\/..\/etc`,
	`/t\\..`,
	"/t/..\\\\..",
}

// jsonDecodedSuffix is what a JSON reader sees for a suffix written into a
// document's text: the escape forms are escapes there, and literal text in an
// Avro string or a single location.
func jsonDecodedSuffix(t *testing.T, suffix string) string {
	t.Helper()
	var s string
	if err := json.Unmarshal([]byte(`"`+suffix+`"`), &s); err != nil {
		t.Fatalf("suffix %q is not a JSON string body: %v", suffix, err)
	}
	return s
}

func icebergRewrites() Rewrites {
	return Rewrites{
		{From: "s3://src/warehouse/raw/t/", To: "gs://dst/warehouse/raw_replica/t/"},
		{From: "s3://src/", To: "gs://dst/replica/"},
	}
}

// Every owned prefix — the table's own and the bucket's — and every place a
// metadata file names a location.
var ownedPrefixes = []string{"s3://src/warehouse/raw/t", "s3://src/warehouse/raw/t/metadata", "s3://src"}

func metadataWith(field, location string) string {
	doc := map[string]string{
		"location":      `"location":"%s"`,
		"manifest-list": `"snapshots":[{"snapshot-id":1,"sequence-number":1,"timestamp-ms":1,"manifest-list":"%s","summary":{"operation":"append"}}]`,
		"metadata-file": `"metadata-log":[{"timestamp-ms":1,"metadata-file":"%s"}]`,
		"statistics":    `"statistics":[{"snapshot-id":1,"statistics-path":"%s","file-size-in-bytes":1,"file-footer-size-in-bytes":1,"blob-metadata":[]}]`,
		"property":      `"properties":{"write.object-storage.path":"%s"}`,
	}[field]
	return `{"format-version":2,"table-uuid":"u",` + strings.Replace(doc, "%s", location, 1) + `}`
}

var metadataFields = []string{"location", "manifest-list", "metadata-file", "statistics", "property"}

func TestApplyRefusesTraversalAfterAnOwnedPrefix(t *testing.T) {
	rw := icebergRewrites()
	for _, prefix := range ownedPrefixes {
		for _, suffix := range unsafeIcebergSuffixes {
			// As a single location, the suffix is literal text — an Avro
			// string carries no escapes — and as JSON decodes it.
			for _, location := range []string{prefix + suffix, prefix + jsonDecodedSuffix(t, suffix)} {
				got, err := rw.Apply(location)
				if err == nil {
					t.Errorf("Apply(%q) = %q, want a refusal", location, got)
					continue
				}
				if !IsUnsafeLocation(err) {
					t.Errorf("Apply(%q): %v is not an unsafe-location refusal", location, err)
				}
			}
		}
	}
}

func TestRewriteJSONRefusesTraversalInEveryMetadataLocation(t *testing.T) {
	rw := icebergRewrites()
	for _, field := range metadataFields {
		for _, prefix := range ownedPrefixes {
			for _, suffix := range unsafeIcebergSuffixes {
				// Written into the document's text: the JSON escape forms are
				// decoded by every reader of the replica's metadata.
				doc := metadataWith(field, prefix+suffix)
				out, err := rw.RewriteJSON([]byte(doc))
				if err == nil {
					t.Errorf("%s %q: rewritten to %s, want a refusal", field, prefix+suffix, out)
					continue
				}
				if !IsUnsafeLocation(err) {
					t.Errorf("%s %q: %v is not an unsafe-location refusal", field, prefix+suffix, err)
				}
			}
			// The whole location JSON-escaped, the prefix included: the
			// document means the same location, and is judged as that.
			escaped := strings.ReplaceAll(prefix+"/t/../../../etc/passwd", "/", `\/`)
			if out, err := rw.RewriteJSON([]byte(metadataWith(field, escaped))); err == nil {
				t.Errorf("%s %q: rewritten to %s, want a refusal", field, escaped, out)
			}
			unicode := strings.ReplaceAll(prefix, "s3:", `s3\u003a`) + `/\u002e\u002e/etc`
			if out, err := rw.RewriteJSON([]byte(metadataWith(field, unicode))); err == nil {
				t.Errorf("%s %q: rewritten to %s, want a refusal", field, unicode, out)
			}
		}
	}
}

func TestRewriteStringsRefusesTraversalInManifestListsAndManifests(t *testing.T) {
	rw := icebergRewrites()
	for _, prefix := range ownedPrefixes {
		for _, suffix := range unsafeIcebergSuffixes {
			for _, location := range []string{prefix + suffix, prefix + jsonDecodedSuffix(t, suffix)} {
				list := manifestListOf(t, location)
				if err := list.RewriteStrings(rw); err == nil || !IsUnsafeLocation(err) {
					t.Errorf("manifest list naming %q: %v, want an unsafe-location refusal", location, err)
				}
				manifest := manifestOf(t, location)
				if err := manifest.RewriteStrings(rw); err == nil || !IsUnsafeLocation(err) {
					t.Errorf("manifest naming %q: %v, want an unsafe-location refusal", location, err)
				}
			}
		}
	}
}

// A prefix matches only at a segment boundary, with the scheme and authority
// exactly as configured; anything else is not the rule's and is left as it is.
func TestRewriteMatchesOnlyAtASegmentBoundary(t *testing.T) {
	rw := Rewrites{{From: "s3://src/warehouse", To: "gs://dst/mirror"}}
	for _, foreign := range []string{
		"s3://src/warehouse-evil/t/x.parquet",
		"s3://src/warehouse.bak/t/x.parquet",
		"s3://src/warehouse%2fx/t/x.parquet",
		"s3://src:9000/warehouse/t/x.parquet",
		"s3://src.evil/warehouse/t/x.parquet",
		"s3://SRC/warehouse/t/x.parquet",
		"s3a://src/warehouse/t/x.parquet",
		"xs3://src/warehouse/t/x.parquet",
		"gs://other/s3://src/warehouse/t/x.parquet",
		"copy-of=s3://src/warehouse/t/x.parquet",
	} {
		if got, err := rw.Apply(foreign); err != nil || got != foreign {
			t.Errorf("Apply(%q) = %q, %v — it is not the rule's and must stay as it is", foreign, got, err)
		}
		doc := metadataWith("location", foreign)
		if out, err := rw.RewriteJSON([]byte(doc)); err != nil || string(out) != doc {
			t.Errorf("RewriteJSON(%s) = %s, %v", doc, out, err)
		}
		list := manifestListOf(t, foreign)
		if err := list.RewriteStrings(rw); err != nil || list.ManifestFiles()[0].Path != foreign {
			t.Errorf("manifest list naming %q: %v, path now %q", foreign, err, list.ManifestFiles()[0].Path)
		}
	}
	for location, want := range map[string]string{
		"s3://src/warehouse":                     "gs://dst/mirror",
		"s3://src/warehouse/":                    "gs://dst/mirror/",
		"s3://src/warehouse/db.db/t/x.parquet":   "gs://dst/mirror/db.db/t/x.parquet",
		"s3://src/warehouse/t/dt=1 2%3A3/x.avro": "gs://dst/mirror/t/dt=1 2%3A3/x.avro",
		"s3://src/warehouse/..hidden/t/x.avro":   "gs://dst/mirror/..hidden/t/x.avro",
	} {
		if got, err := rw.Apply(location); err != nil || got != want {
			t.Errorf("Apply(%q) = %q, %v, want %q", location, got, err, want)
		}
		out, err := rw.RewriteJSON([]byte(metadataWith("location", location)))
		if err != nil || !strings.Contains(string(out), `"location":"`+want+`"`) {
			t.Errorf("RewriteJSON(%q) = %s, %v, want %q", location, out, err, want)
		}
	}
	// A JSON-escaped spelling of a safe owned location is the location: it is
	// rewritten, and written back plainly.
	out, err := rw.RewriteJSON([]byte(metadataWith("location", `s3:\/\/src\/warehouse\/t`)))
	if err != nil || !strings.Contains(string(out), `"location":"gs://dst/mirror/t"`) {
		t.Errorf("escaped owned location: %s, %v", out, err)
	}
}

// The longest owning prefix wins in every form, whatever order the rules are
// listed in: a table's own map is never pre-empted by the bucket's.
func TestLongestPrefixWins(t *testing.T) {
	rw := Rewrites{
		{From: "s3://src/", To: "gs://dst/replica/"},
		{From: "s3://src/warehouse/raw/t/", To: "gs://dst/warehouse/raw_replica/t/"},
	}
	for location, want := range map[string]string{
		"s3://src/warehouse/raw/t/metadata/m.avro": "gs://dst/warehouse/raw_replica/t/metadata/m.avro",
		"s3://src/warehouse/raw/t":                 "gs://dst/warehouse/raw_replica/t",
		"s3://src/warehouse/raw/t-other/x.parquet": "gs://dst/replica/warehouse/raw/t-other/x.parquet",
	} {
		if got, err := rw.Apply(location); err != nil || got != want {
			t.Errorf("Apply(%q) = %q, %v, want %q", location, got, err, want)
		}
	}
}

// The prefixes themselves are Artio's settings or a catalog's answer, and an
// unclean one is refused rather than cleaned.
func TestValidateRefusesUncleanPrefixes(t *testing.T) {
	for _, rw := range []Rewrites{
		{{From: "s3://src/warehouse/..", To: "gs://dst/mirror"}},
		{{From: "s3://src/warehouse", To: "gs://dst/mirror/../.."}},
		{{From: "s3://src/warehouse", To: "gs://dst/mirror/%2e%2e"}},
		{{From: "s3://src//warehouse", To: "gs://dst/mirror"}},
		{{From: "warehouse", To: "gs://dst/mirror"}},
	} {
		if err := rw.Validate(); err == nil {
			t.Errorf("Validate(%v) accepted", rw)
		}
	}
	if err := icebergRewrites().Validate(); err != nil {
		t.Errorf("Validate refused clean prefixes: %v", err)
	}
}

func manifestListOf(t *testing.T, location string) *AvroFile {
	t.Helper()
	return avroFileOf(t, `{"type":"record","name":"manifest_file","fields":[
	  {"name":"manifest_path","type":"string","field-id":500},
	  {"name":"manifest_length","type":"long","field-id":501},
	  {"name":"added_snapshot_id","type":"long","field-id":503}]}`,
		map[string]any{"manifest_path": location, "manifest_length": int64(1), "added_snapshot_id": int64(1)})
}

func manifestOf(t *testing.T, location string) *AvroFile {
	t.Helper()
	return avroFileOf(t, `{"type":"record","name":"manifest_entry","fields":[
	  {"name":"status","type":"int","field-id":0},
	  {"name":"data_file","type":{"type":"record","name":"r2","fields":[
	     {"name":"content","type":"int","field-id":134},
	     {"name":"file_path","type":"string","field-id":100},
	     {"name":"file_size_in_bytes","type":"long","field-id":104}]},"field-id":2}]}`,
		map[string]any{"status": 1, "data_file": map[string]any{"content": 0, "file_path": location, "file_size_in_bytes": int64(1)}})
}

func avroFileOf(t *testing.T, schemaJSON string, rec map[string]any) *AvroFile {
	t.Helper()
	var buf bytes.Buffer
	enc, err := ocf.NewEncoderWithSchema(avro.MustParse(schemaJSON), &buf)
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
	return f
}
