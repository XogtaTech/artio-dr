// Package iceberg reads what an Iceberg table says about itself — its
// metadata file, the manifest list a snapshot names, the manifests that name
// the data files — and rewrites the locations in each for a lake somewhere
// else. Nothing here plans a query; it is the minimum a replicator needs.
package iceberg

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"sort"
	"strings"
)

// Snapshot is one entry of a table's snapshot list.
type Snapshot struct {
	ID             int64             `json:"snapshot-id"`
	ParentID       *int64            `json:"parent-snapshot-id"`
	SequenceNumber int64             `json:"sequence-number"`
	TimestampMS    int64             `json:"timestamp-ms"`
	ManifestList   string            `json:"manifest-list"`
	Summary        map[string]string `json:"summary"`
	SchemaID       *int              `json:"schema-id"`
}

// TableMetadata is the part of a metadata file a replicator reads. Raw keeps
// the whole document, so a rewrite touches only what it means to.
type TableMetadata struct {
	FormatVersion     int    `json:"format-version"`
	TableUUID         string `json:"table-uuid"`
	Location          string `json:"location"`
	CurrentSnapshotID int64  `json:"current-snapshot-id"`
	LastUpdatedMS     int64  `json:"last-updated-ms"`
	// NextRowID is the row id a format-version 3 table would give the next
	// row written to it. Absent below v3, where rows have no lineage.
	NextRowID       *int64            `json:"next-row-id"`
	CurrentSchemaID int               `json:"current-schema-id"`
	Schemas         []json.RawMessage `json:"schemas"`
	Snapshots       []Snapshot        `json:"snapshots"`
	SnapshotLog     []struct {
		SnapshotID  int64 `json:"snapshot-id"`
		TimestampMS int64 `json:"timestamp-ms"`
	} `json:"snapshot-log"`
	MetadataLog []struct {
		TimestampMS int64 `json:"timestamp-ms"`
	} `json:"metadata-log"`
	Properties map[string]string          `json:"properties"`
	Raw        map[string]json.RawMessage `json:"-"`
}

// Gzipped reports whether a metadata file is compressed, which the property
// write.metadata.compression-codec makes it and which Unity Catalog makes
// every one of its own (they are named .gz.metadata.json).
func Gzipped(body []byte) bool {
	return len(body) > 2 && body[0] == 0x1f && body[1] == 0x8b
}

// PlainMetadata is a metadata file's JSON, decompressed if it was compressed.
func PlainMetadata(body []byte) ([]byte, error) {
	if !Gzipped(body) {
		return body, nil
	}
	zr, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	defer zr.Close()
	out, err := io.ReadAll(zr)
	if err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	return out, nil
}

// GzipMetadata compresses a metadata file the way a compressed one arrived,
// so a copy of one keeps the name it has and stays readable under it.
func GzipMetadata(body []byte) ([]byte, error) {
	var out bytes.Buffer
	zw := gzip.NewWriter(&out)
	if _, err := zw.Write(body); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

// ParseMetadata reads a metadata file, compressed or not.
func ParseMetadata(raw []byte) (*TableMetadata, error) {
	body, err := PlainMetadata(raw)
	if err != nil {
		return nil, err
	}
	var m TableMetadata
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	if err := json.Unmarshal(body, &m.Raw); err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	if m.FormatVersion < 1 || m.FormatVersion > 3 {
		return nil, fmt.Errorf("iceberg: metadata: format version %d is not one this reader knows", m.FormatVersion)
	}
	return &m, nil
}

// SnapshotsInOrder is the snapshot list by sequence number, then by time —
// the order a replica must receive them in.
func (m *TableMetadata) SnapshotsInOrder() []Snapshot {
	out := append([]Snapshot(nil), m.Snapshots...)
	sort.SliceStable(out, func(i, j int) bool {
		if out[i].SequenceNumber != out[j].SequenceNumber {
			return out[i].SequenceNumber < out[j].SequenceNumber
		}
		return out[i].TimestampMS < out[j].TimestampMS
	})
	return out
}

// Snapshot finds a snapshot by id.
func (m *TableMetadata) Snapshot(id int64) (Snapshot, bool) {
	for _, s := range m.Snapshots {
		if s.ID == id {
			return s, true
		}
	}
	return Snapshot{}, false
}

// SchemaByID returns the raw schema document with the given id, or the
// current one for a nil id.
func (m *TableMetadata) SchemaByID(id *int) (json.RawMessage, error) {
	want := m.CurrentSchemaID
	if id != nil {
		want = *id
	}
	for _, raw := range m.Schemas {
		var probe struct {
			SchemaID int `json:"schema-id"`
		}
		if err := json.Unmarshal(raw, &probe); err == nil && probe.SchemaID == want {
			return raw, nil
		}
	}
	if len(m.Schemas) == 0 {
		if raw, ok := m.Raw["schema"]; ok {
			return raw, nil
		}
	}
	return nil, fmt.Errorf("iceberg: metadata has no schema with id %d", want)
}

// Rewrite maps every location under one prefix to another. A location is a
// string that begins with the source prefix.
type Rewrite struct {
	From string
	To   string
}

// Rewrites is an ordered list of prefix maps: the first whose prefix
// matches wins, so a table's own location can map to where its catalog
// wants it while everything else in the bucket maps under a replica prefix.
type Rewrites []Rewrite

// Apply rewrites one string.
func (rs Rewrites) Apply(s string) string {
	for _, r := range rs {
		if r.From == "" {
			continue
		}
		if strings.HasPrefix(s, r.From) {
			return r.To + s[len(r.From):]
		}
		// A table's location is written without its trailing slash; the
		// rule for it, with one, still means that very location.
		if strings.HasSuffix(r.From, "/") && s == strings.TrimSuffix(r.From, "/") {
			return strings.TrimSuffix(r.To, "/")
		}
	}
	return s
}

// RewriteJSON rewrites every location in a JSON document's text, the
// longest source prefixes first so a table's own map is not pre-empted by
// the bucket's. Locations are the only strings a metadata file holds that
// begin with a scheme, so text replacement is exact here.
func (rs Rewrites) RewriteJSON(body []byte) []byte {
	ordered := append(Rewrites(nil), rs...)
	sort.SliceStable(ordered, func(i, j int) bool { return len(ordered[i].From) > len(ordered[j].From) })
	text := string(body)
	// Replace through placeholders so a later, shorter prefix cannot match
	// inside an earlier replacement's result.
	for i, r := range ordered {
		if r.From == "" {
			continue
		}
		if strings.HasSuffix(r.From, "/") {
			// The bare location, as a whole JSON string.
			text = strings.ReplaceAll(text, `"`+strings.TrimSuffix(r.From, "/")+`"`, fmt.Sprintf("\x00bare%d\x00", i))
		}
		text = strings.ReplaceAll(text, r.From, fmt.Sprintf("\x00rw%d\x00", i))
	}
	for i, r := range ordered {
		text = strings.ReplaceAll(text, fmt.Sprintf("\x00bare%d\x00", i), `"`+strings.TrimSuffix(r.To, "/")+`"`)
		text = strings.ReplaceAll(text, fmt.Sprintf("\x00rw%d\x00", i), r.To)
	}
	return []byte(text)
}

// SchemaField is one top-level column of a schema, as a replica has to match
// it: the id that names it in a data file, the name, whether it is required
// and what it holds.
type SchemaField struct {
	ID       int             `json:"id"`
	Name     string          `json:"name"`
	Required bool            `json:"required"`
	Type     json.RawMessage `json:"type"`
}

// SchemaFields reads the columns of a schema document.
func SchemaFields(raw json.RawMessage) ([]SchemaField, error) {
	var doc struct {
		Fields []SchemaField `json:"fields"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("iceberg: schema: %w", err)
	}
	return doc.Fields, nil
}

// FieldIDs is the id a schema gives each of its top-level columns, which is
// what a data file has to carry for a catalog that reads columns by id.
func FieldIDs(raw json.RawMessage) (map[string]int, error) {
	fields, err := SchemaFields(raw)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int, len(fields))
	for _, f := range fields {
		out[f.Name] = f.ID
	}
	return out, nil
}

// SchemaFingerprint is what makes two schemas the same schema across two
// catalogs. Schema ids are the catalog's own — a replica's are assigned as
// it takes each schema, and need not be the source's — so a snapshot's
// schema has to be found in the replica by what it says rather than by the
// number the source filed it under.
func SchemaFingerprint(raw json.RawMessage) (string, error) {
	fields, err := SchemaFields(raw)
	if err != nil {
		return "", err
	}
	var b strings.Builder
	for _, f := range fields {
		var typ any
		if err := json.Unmarshal(f.Type, &typ); err != nil {
			return "", fmt.Errorf("iceberg: schema: %w", err)
		}
		// Through any, so a type written as an object comes back with its
		// keys in one order whichever order the catalog wrote them in.
		canonical, err := json.Marshal(typ)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%d\x1f%s\x1f%t\x1f%s\x1e", f.ID, f.Name, f.Required, canonical)
	}
	return b.String(), nil
}

// SchemaIDOf is the id under which a metadata document files a schema with
// the given fingerprint.
func (m *TableMetadata) SchemaIDOf(fingerprint string) (int, bool) {
	for _, raw := range m.Schemas {
		got, err := SchemaFingerprint(raw)
		if err != nil || got != fingerprint {
			continue
		}
		var probe struct {
			SchemaID int `json:"schema-id"`
		}
		if json.Unmarshal(raw, &probe) == nil {
			return probe.SchemaID, true
		}
	}
	return 0, false
}

// LatestTimestampMS is the most recent moment the table records, over its
// last update, its snapshots and the two logs. A catalog that keeps its own
// metadata may refuse an update stamped before it.
func (m *TableMetadata) LatestTimestampMS() int64 {
	latest := m.LastUpdatedMS
	for _, s := range m.Snapshots {
		if s.TimestampMS > latest {
			latest = s.TimestampMS
		}
	}
	for _, e := range m.SnapshotLog {
		if e.TimestampMS > latest {
			latest = e.TimestampMS
		}
	}
	for _, e := range m.MetadataLog {
		if e.TimestampMS > latest {
			latest = e.TimestampMS
		}
	}
	return latest
}

// WithoutProperties returns a metadata document with the named table
// properties taken out, or the document itself when it has none of them.
//
// A table's write.data.path and write.metadata.path say where that table's
// files are kept, and a replica's are somewhere else: the replicator has just
// decided where. Carrying them over would point a later writer back at the
// source's storage, and a catalog may refuse them outright — BigLake answers
// "Setting 'write.data.path' is not allowed for catalogs in this project" to
// a table registered with one.
func WithoutProperties(body []byte, names ...string) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	raw, ok := doc["properties"]
	if !ok {
		return body, nil
	}
	var props map[string]json.RawMessage
	if err := json.Unmarshal(raw, &props); err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	found := false
	for _, name := range names {
		if _, has := props[name]; has {
			delete(props, name)
			found = true
		}
	}
	if !found {
		return body, nil
	}
	edited, err := json.Marshal(props)
	if err != nil {
		return nil, err
	}
	doc["properties"] = edited
	return json.Marshal(doc)
}

// The fields format version 3 added to a metadata document, and which a
// version 2 document must not carry: the table's row-id counter, and, on
// every snapshot, the range of row ids that snapshot claims. They are read
// off the live tables rather than remembered — a Unity Catalog v3 table's
// metadata carries next-row-id at the top level and first-row-id/added-rows
// on each snapshot, and its v2 tables carry none of the three.
const (
	nextRowIDKey  = "next-row-id"
	firstRowIDKey = "first-row-id"
	addedRowsKey  = "added-rows"
	// rowLineageKey is the switch a v3 table would carry for row lineage.
	// No table this has met writes it, and a v2 reader ignores what it does
	// not know, but a document that says version 2 should not claim it.
	rowLineageKey = "row-lineage"
)

// AtFormatVersion returns the metadata document written at format version
// to, taking out what a lower version has no way to say.
//
// It is the answer to a replica that must not raise its target's version: a
// version 3 source's document, copied as it is, would make a version 2 table
// a version 3 one on the next pointer swing, and readers that stop at
// version 2 — Athena and Glue today — would stop reading it. Lowering the
// number alone is not enough; the fields that only version 3 defines have to
// go with it, or the document says version 2 and reads as version 3.
//
// Only ever called to lower: a document already at or below to comes back
// untouched, because raising a version is a decision about content, not a
// rewrite of a document.
func AtFormatVersion(body []byte, to int) ([]byte, error) {
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, fmt.Errorf("iceberg: metadata: %w", err)
	}
	var was int
	if err := json.Unmarshal(doc["format-version"], &was); err != nil {
		return nil, fmt.Errorf("iceberg: metadata: format-version: %w", err)
	}
	if was <= to {
		return body, nil
	}
	version, err := json.Marshal(to)
	if err != nil {
		return nil, err
	}
	doc["format-version"] = version
	delete(doc, nextRowIDKey)
	delete(doc, rowLineageKey)
	if raw, ok := doc["snapshots"]; ok {
		var snapshots []map[string]json.RawMessage
		if err := json.Unmarshal(raw, &snapshots); err != nil {
			return nil, fmt.Errorf("iceberg: metadata: snapshots: %w", err)
		}
		for _, s := range snapshots {
			delete(s, firstRowIDKey)
			delete(s, addedRowsKey)
		}
		if doc["snapshots"], err = json.Marshal(snapshots); err != nil {
			return nil, err
		}
	}
	return json.Marshal(doc)
}
