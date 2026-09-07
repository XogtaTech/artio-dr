package icebergrepl

// What format version a replica is written in.
//
// A table's format version is not the replicator's to change. It is the
// contract between the table and whatever reads it: Athena and Glue read up
// to version 2 today, so a replica that arrives at version 3 in a lake whose
// tables are version 2 has quietly taken the primary cloud's query engine
// away from it. Found live — a version 3 Unity Catalog table replicated to
// BigLake landed there as version 3 beside version 2 tables of the same
// shape.
//
// So: a replica never raises the version of a table that already exists. The
// target's version is the one the incoming snapshots are written in, and the
// fields only the source's version defines are dropped on the way. A version
// the content genuinely cannot be said in is refused rather than written as
// something a reader would misread.

import (
	"fmt"

	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// rowDeletesFormatVersion is the version Iceberg introduced row-level delete
// files in. Below it a table can only say which whole files it holds.
//
// Not to be confused with deleteFilesFormatVersion, which is higher and is
// not the specification's: it is what a catalog that places its own tables
// demands before it will take a delete file at all.
const rowDeletesFormatVersion = 2

// targetFormatVersion is the format version the replica's snapshots are
// written in, or an error when the source's content cannot be said in it.
func targetFormatVersion(src, target *iceberg.TableMetadata) (int, error) {
	if target == nil {
		// No replica yet, so no version to preserve: the table is created at
		// the version its content needs. For a target the replicator
		// registers from a rewritten metadata file that is the source's own
		// version, which is what the document already says; for a catalog
		// that places its own tables it is replicaFormatVersion's answer,
		// which the create request carries.
		return src.FormatVersion, nil
	}
	if target.FormatVersion >= src.FormatVersion {
		// The target keeps its version, which is the whole rule read the
		// other way: lowering a replica to match a version 2 source would be
		// the same silent change of contract that raising one is, and the
		// content of a version 2 table is already sayable at version 3 —
		// every field version 3 added is optional or inherited. So nothing
		// is dropped here and nothing added. Said out loud because it is a
		// case that was considered rather than one that was missed.
		//
		// Supplying what a version 3 replica of a version 2 source wants —
		// the row ids the manifests were written before there were any — is
		// a separate question from this one, and one only the placing path
		// answers today (rowLineage). A registered target that demands them
		// refuses the commit rather than taking a wrong answer: BigLake
		// answers 400 "added-rows and first-row-id are required for V3
		// tables snapshots", measured against a version 3 table there.
		return target.FormatVersion, nil
	}
	if err := expressibleAt(src, target.FormatVersion); err != nil {
		return 0, fmt.Errorf("the source is at format version %d and the replica at %d, which it keeps: %w",
			src.FormatVersion, target.FormatVersion, err)
	}
	return target.FormatVersion, nil
}

// expressibleAt answers what the source holds that the given version cannot,
// from the snapshot summaries alone — no manifest is read here.
//
// One thing is refused this early: row-level deletes below version 2, the
// version that introduced them. Everything version 3 added on top of version
// 2 is either derivable or absent from a lake that uses neither row lineage
// nor deletion vectors, and comes out as the manifests are copied. The one
// exception a summary cannot see is a deletion vector, which is refused where
// it is met — DropRowLineage reads the entry, and the snapshot being replayed
// names itself around the error.
func expressibleAt(src *iceberg.TableMetadata, version int) error {
	if version >= rowDeletesFormatVersion {
		return nil
	}
	for _, s := range src.SnapshotsInOrder() {
		if snapshotHasDeleteFiles(s) {
			return fmt.Errorf("snapshot %d carries row-level delete files, which format version %d cannot hold; "+
				"the replica would read as a table with rows that are in fact deleted", s.ID, version)
		}
	}
	return nil
}
