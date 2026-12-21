package readiness

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// maxMismatches bounds the mismatches stored per dataset; the count is kept in
// full.
const maxMismatches = 20

// TableInfo is what reconciliation reads of one metastore table.
type TableInfo struct {
	Exists     bool
	TableType  string
	Location   string
	Parameters map[string]string
}

func (info TableInfo) isView() bool {
	return strings.EqualFold(info.TableType, "VIRTUAL_VIEW") || strings.EqualFold(info.TableType, "MATERIALIZED_VIEW")
}

func (info TableInfo) isIceberg() bool {
	return strings.EqualFold(info.Parameters["table_type"], "ICEBERG")
}

func (info TableInfo) transactional() bool {
	return strings.EqualFold(strings.TrimSpace(info.Parameters["transactional"]), "true")
}

// Metastore is the read side of a Hive Metastore reconciliation needs.
type Metastore interface {
	TableNames(ctx context.Context, database string) ([]string, error)
	// Table reports Exists false, not an error, for a table that is absent.
	Table(ctx context.Context, database, table string) (TableInfo, error)
	PartitionCount(ctx context.Context, database, table string) (int64, error)
}

// FileCounter counts the files under a filesystem path. HDFS answers it with
// one getContentSummary call.
type FileCounter interface {
	FileCount(path string) (int64, error)
}

// Reconciler compares a dataset on DR with the primary: table presence and
// type, partition counts, file counts where both locations are on HDFS, and
// the current snapshot ID of Iceberg tables. It is a metadata comparison — it
// reads no file contents — so it is cheap enough to run before every
// promotion decision.
type Reconciler struct {
	Primary Metastore
	DR      Metastore
	// PrimaryFiles and DRFiles count files; nil skips file counts, with a
	// note.
	PrimaryFiles FileCounter
	DRFiles      FileCounter
	InScope      InScope
	// Settle, when positive, re-checks mismatched tables once after waiting
	// it out, so a change still in flight is not reported as divergence.
	Settle time.Duration
	Sleep  func(context.Context, time.Duration)
	Now    func() time.Time
}

type tableComparison struct {
	mismatches        []Mismatch
	partitions        [2]int64
	files             [2]int64
	filesCompared     bool
	snapshotCompared  bool
	unlistedLocations bool
}

// Reconcile compares one dataset and returns the result to record.
func (reconciler Reconciler) Reconcile(ctx context.Context, dataset Dataset, by string) Reconciliation {
	now := time.Now
	if reconciler.Now != nil {
		now = reconciler.Now
	}
	// Stamped with the start: everything it reports was true no earlier.
	result := Reconciliation{Dataset: dataset.Name, By: by, At: now().UTC()}
	// The ID is what a reconciliation waiver pins to; RecordReconciliation
	// assigns one if this fails.
	result.ID, _ = newID()
	database := strings.ToLower(dataset.Database)

	primaryTables, err := reconciler.tablesOf(ctx, reconciler.Primary, dataset)
	if err != nil {
		result.Error = "list primary tables: " + err.Error()
		return result
	}
	drTables, err := reconciler.tablesOf(ctx, reconciler.DR, dataset)
	if err != nil {
		result.Error = "list DR tables: " + err.Error()
		return result
	}

	var compared []string
	comparisons := map[string]tableComparison{}
	for _, table := range primaryTables {
		if reconciler.InScope != nil && !reconciler.InScope(database, table) {
			result.Skipped = append(result.Skipped, SkippedTable{Object: database + "." + table, Reason: ReasonOutOfScope})
			continue
		}
		comparison, skip, err := reconciler.compare(ctx, database, table)
		if err != nil {
			result.Error = err.Error()
			return result
		}
		if skip != "" {
			result.Skipped = append(result.Skipped, SkippedTable{Object: database + "." + table, Reason: skip})
			continue
		}
		compared = append(compared, table)
		comparisons[table] = comparison
	}
	var extra []Mismatch
	primarySet := map[string]bool{}
	for _, table := range primaryTables {
		primarySet[table] = true
	}
	for _, table := range drTables {
		if !primarySet[table] && (reconciler.InScope == nil || reconciler.InScope(database, table)) {
			extra = append(extra, Mismatch{Object: database + "." + table, Check: "table",
				Primary: "absent", DR: "present"})
		}
	}

	// One settle pass for whatever disagreed: replication runs while this
	// reads, and a partition added a moment ago is lag, not divergence.
	if reconciler.Settle > 0 && (len(extra) > 0 || anyMismatch(comparisons)) {
		sleep := reconciler.Sleep
		if sleep == nil {
			sleep = func(ctx context.Context, wait time.Duration) {
				select {
				case <-ctx.Done():
				case <-time.After(wait):
				}
			}
		}
		sleep(ctx, reconciler.Settle)
		for table, comparison := range comparisons {
			if len(comparison.mismatches) == 0 {
				continue
			}
			again, _, err := reconciler.compare(ctx, database, table)
			if err != nil {
				result.Error = err.Error()
				return result
			}
			comparisons[table] = again
		}
		if len(extra) > 0 {
			drTables, err = reconciler.tablesOf(ctx, reconciler.DR, dataset)
			if err != nil {
				result.Error = "list DR tables: " + err.Error()
				return result
			}
			primaryTables, err = reconciler.tablesOf(ctx, reconciler.Primary, dataset)
			if err != nil {
				result.Error = "list primary tables: " + err.Error()
				return result
			}
			primarySet = map[string]bool{}
			for _, table := range primaryTables {
				primarySet[table] = true
			}
			extra = extra[:0]
			for _, table := range drTables {
				if !primarySet[table] && (reconciler.InScope == nil || reconciler.InScope(database, table)) {
					extra = append(extra, Mismatch{Object: database + "." + table, Check: "table",
						Primary: "absent", DR: "present"})
				}
			}
		}
	}

	var mismatches []Mismatch
	unlisted := 0
	result.Totals.PrimaryTables = int64(len(compared))
	for _, table := range compared {
		comparison := comparisons[table]
		mismatches = append(mismatches, comparison.mismatches...)
		result.Totals.PrimaryPartitions += comparison.partitions[0]
		result.Totals.DRPartitions += comparison.partitions[1]
		result.Totals.PrimaryFiles += comparison.files[0]
		result.Totals.DRFiles += comparison.files[1]
		if comparison.filesCompared {
			result.Totals.FilesCompared++
		}
		if comparison.snapshotCompared {
			result.Totals.SnapshotsCompared++
		}
		if comparison.unlistedLocations {
			unlisted++
		}
		if !hasCheck(comparison.mismatches, "table") {
			result.Totals.DRTables++
		}
	}
	mismatches = append(mismatches, extra...)
	result.Totals.DRTables += int64(len(extra))
	result.TablesCompared = len(compared)
	result.MismatchCount = len(mismatches)
	if len(mismatches) > maxMismatches {
		mismatches = mismatches[:maxMismatches]
	}
	result.Mismatches = mismatches
	if reconciler.PrimaryFiles == nil || reconciler.DRFiles == nil {
		result.Notes = append(result.Notes, "file counts not compared: no HDFS client for one side "+
			"(the DR metastore's sink is not an HDFS sink)")
	} else if unlisted > 0 {
		result.Notes = append(result.Notes, fmt.Sprintf("file counts not compared for %d table(s) whose "+
			"location is not on HDFS", unlisted))
	}
	if len(compared) == 0 && len(extra) == 0 {
		result.Notes = append(result.Notes, "no tables of this dataset exist on the primary")
	}
	result.Passed = result.MismatchCount == 0
	return result
}

func anyMismatch(comparisons map[string]tableComparison) bool {
	for _, comparison := range comparisons {
		if len(comparison.mismatches) > 0 {
			return true
		}
	}
	return false
}

func hasCheck(mismatches []Mismatch, check string) bool {
	for _, mismatch := range mismatches {
		if mismatch.Check == check {
			return true
		}
	}
	return false
}

func (reconciler Reconciler) tablesOf(ctx context.Context, metastore Metastore, dataset Dataset) ([]string, error) {
	names, err := metastore.TableNames(ctx, strings.ToLower(dataset.Database))
	if err != nil {
		return nil, err
	}
	var tables []string
	for _, name := range names {
		name = strings.ToLower(name)
		if dataset.Covers(dataset.Database, name) {
			tables = append(tables, name)
		}
	}
	sort.Strings(tables)
	return tables, nil
}

// compare checks one table. A non-empty skip is the reason (ReasonACID,
// ReasonDroppedDuringReconcile) the table is not compared at all.
func (reconciler Reconciler) compare(ctx context.Context, database, table string) (tableComparison, string, error) {
	var comparison tableComparison
	object := database + "." + table
	primary, err := reconciler.Primary.Table(ctx, database, table)
	if err != nil {
		return comparison, "", fmt.Errorf("read primary table %s: %w", object, err)
	}
	if !primary.Exists {
		// Dropped between the listing and now.
		return comparison, ReasonDroppedDuringReconcile, nil
	}
	if primary.transactional() {
		return comparison, ReasonACID, nil
	}
	dr, err := reconciler.DR.Table(ctx, database, table)
	if err != nil {
		return comparison, "", fmt.Errorf("read DR table %s: %w", object, err)
	}
	mismatch := func(check, primaryValue, drValue string) {
		comparison.mismatches = append(comparison.mismatches,
			Mismatch{Object: object, Check: check, Primary: primaryValue, DR: drValue})
	}
	if !dr.Exists {
		mismatch("table", "present", "absent")
		return comparison, "", nil
	}
	if !strings.EqualFold(primary.TableType, dr.TableType) {
		mismatch("tableType", primary.TableType, dr.TableType)
	}
	if primary.isView() {
		return comparison, "", nil
	}

	primaryPartitions, err := reconciler.Primary.PartitionCount(ctx, database, table)
	if err != nil {
		return comparison, "", fmt.Errorf("count primary partitions of %s: %w", object, err)
	}
	drPartitions, err := reconciler.DR.PartitionCount(ctx, database, table)
	if err != nil {
		return comparison, "", fmt.Errorf("count DR partitions of %s: %w", object, err)
	}
	comparison.partitions = [2]int64{primaryPartitions, drPartitions}
	if primaryPartitions != drPartitions {
		mismatch("partitions", strconv.FormatInt(primaryPartitions, 10), strconv.FormatInt(drPartitions, 10))
	}

	if primary.isIceberg() {
		if snapshot := primary.Parameters["current-snapshot-id"]; snapshot != "" {
			comparison.snapshotCompared = true
			if drSnapshot := dr.Parameters["current-snapshot-id"]; drSnapshot != snapshot {
				mismatch("icebergSnapshot", snapshot, valueOr(drSnapshot, "none"))
			}
		}
	}

	if reconciler.PrimaryFiles != nil && reconciler.DRFiles != nil {
		primaryPath, primaryOK := hdfsPath(primary.Location)
		drPath, drOK := hdfsPath(dr.Location)
		if !primaryOK || !drOK {
			comparison.unlistedLocations = true
			return comparison, "", nil
		}
		primaryFiles, err := reconciler.PrimaryFiles.FileCount(primaryPath)
		if err != nil {
			return comparison, "", fmt.Errorf("count primary files of %s under %s: %w", object, primaryPath, err)
		}
		drFiles, err := reconciler.DRFiles.FileCount(drPath)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				drFiles = 0
			} else {
				return comparison, "", fmt.Errorf("count DR files of %s under %s: %w", object, drPath, err)
			}
		}
		comparison.files = [2]int64{primaryFiles, drFiles}
		comparison.filesCompared = true
		if primaryFiles != drFiles {
			mismatch("files", strconv.FormatInt(primaryFiles, 10), strconv.FormatInt(drFiles, 10))
		}
	}
	return comparison, "", nil
}

func valueOr(value, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

// hdfsPath returns the filesystem path of an HDFS (or authority-less)
// location. Object-store locations are not counted here.
func hdfsPath(location string) (string, bool) {
	location = strings.TrimSpace(location)
	if location == "" {
		return "", false
	}
	parsed, err := url.Parse(location)
	if err != nil {
		return "", false
	}
	switch strings.ToLower(parsed.Scheme) {
	case "", "hdfs", "viewfs":
		if parsed.Path == "" {
			return "/", true
		}
		return parsed.Path, true
	default:
		return "", false
	}
}
