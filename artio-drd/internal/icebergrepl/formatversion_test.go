package icebergrepl

import (
	"fmt"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// tableAt is a metadata document of the given format version whose snapshots
// carry the given summaries — enough for the version decision, which reads
// nothing else and needs no catalog.
func tableAt(t *testing.T, version int, summaries ...string) *iceberg.TableMetadata {
	t.Helper()
	snapshots := make([]string, 0, len(summaries))
	for i, summary := range summaries {
		if summary == "" {
			summary = `"operation":"append"`
		}
		snapshots = append(snapshots, fmt.Sprintf(
			`{"snapshot-id":%d,"sequence-number":%d,"timestamp-ms":%d,"manifest-list":"gs://l/t/metadata/s%d.avro","summary":{%s}}`,
			i+1, i+1, 10*(i+1), i+1, summary))
	}
	doc := fmt.Sprintf(`{"format-version":%d,"table-uuid":"u","location":"gs://l/t","current-schema-id":0,
	  "current-snapshot-id":%d,"schemas":[{"schema-id":0,"fields":[]}],"snapshots":[%s]}`,
		version, len(summaries), strings.Join(snapshots, ","))
	m, err := iceberg.ParseMetadata([]byte(doc))
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// A replica never raises the format version of a table that already exists.
// Athena and Glue read up to version 2, so a version 3 source landing in a
// version 2 table has to be written at version 2 — found live, where a
// version 3 Unity table replicated to BigLake arrived at version 3 beside
// version 2 tables of the same shape.
func TestTargetFormatVersionNeverRaisesAnExistingReplica(t *testing.T) {
	v3 := tableAt(t, 3, "", `"added-delete-files":"1","total-delete-files":"1"`)
	v2 := tableAt(t, 2, "")
	got, err := targetFormatVersion(v3, v2)
	if err != nil {
		t.Fatalf("a version 3 source into a version 2 replica: %v", err)
	}
	if got != 2 {
		t.Fatalf("the replica would be written at version %d, want the 2 it already is", got)
	}
}

// The other way round is not a decision to make: version 3 reads a version 2
// manifest as it stands, so the target keeps the version it chose, and
// lowering it to match the source would be the same silent change of
// contract in the other direction.
func TestTargetFormatVersionLeavesAHigherReplicaAlone(t *testing.T) {
	got, err := targetFormatVersion(tableAt(t, 2, ""), tableAt(t, 3, ""))
	if err != nil {
		t.Fatal(err)
	}
	if got != 3 {
		t.Fatalf("a version 3 replica was lowered to %d", got)
	}
}

// Equal versions, and a replica that does not exist yet: the source's own,
// which for a target the replicator registers is what its document already
// says and for a catalog that places its own tables is what the create
// request asked for.
func TestTargetFormatVersionOfANewReplicaIsTheSources(t *testing.T) {
	for _, version := range []int{1, 2, 3} {
		src := tableAt(t, version, "")
		got, err := targetFormatVersion(src, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got != version {
			t.Fatalf("a new replica of a version %d source would be created at %d", version, got)
		}
		if got, err = targetFormatVersion(src, tableAt(t, version, "")); err != nil || got != version {
			t.Fatalf("a replica already at version %d was moved to %d (%v)", version, got, err)
		}
	}
}

// What cannot be lowered is refused, naming the snapshot and why, rather
// than written as something a reader would take for a whole table. Version 1
// has no row-level deletes at all: a replica of a source that has them would
// read as a table whose deleted rows are still there.
func TestTargetFormatVersionRefusesWhatTheVersionCannotHold(t *testing.T) {
	src := tableAt(t, 2, "", `"added-delete-files":"1","total-delete-files":"1"`)
	_, err := targetFormatVersion(src, tableAt(t, 1, ""))
	if err == nil {
		t.Fatal("a source with delete files was quietly written at version 1")
	}
	if !strings.Contains(err.Error(), "snapshot 2") || !strings.Contains(err.Error(), "delete") {
		t.Fatalf("the refusal does not say which snapshot and why: %v", err)
	}
	// A source with nothing to lose is not refused.
	if _, err := targetFormatVersion(tableAt(t, 2, "", ""), tableAt(t, 1, "")); err != nil {
		t.Fatalf("a source with no deletes was refused: %v", err)
	}
}
