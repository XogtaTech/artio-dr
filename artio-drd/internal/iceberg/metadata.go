// Package iceberg reads what an Iceberg table says about itself — its
// metadata file, the manifest list a snapshot names, the manifests that name
// the data files — and rewrites the locations in each for a lake somewhere
// else. Nothing here plans a query; it is the minimum a replicator needs.
package iceberg

import (
	"encoding/json"
	"fmt"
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
	FormatVersion     int               `json:"format-version"`
	TableUUID         string            `json:"table-uuid"`
	Location          string            `json:"location"`
	CurrentSnapshotID int64             `json:"current-snapshot-id"`
	CurrentSchemaID   int               `json:"current-schema-id"`
	Schemas           []json.RawMessage `json:"schemas"`
	Snapshots         []Snapshot        `json:"snapshots"`
	SnapshotLog       []struct {
		SnapshotID  int64 `json:"snapshot-id"`
		TimestampMS int64 `json:"timestamp-ms"`
	} `json:"snapshot-log"`
	Properties map[string]string          `json:"properties"`
	Raw        map[string]json.RawMessage `json:"-"`
}

// ParseMetadata reads a metadata file.
func ParseMetadata(body []byte) (*TableMetadata, error) {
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
