package readiness

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

// Stream is the replication stream's own state, reported beside the datasets
// so the difference between "caught up" and "ready" is visible on one page.
type Stream struct {
	Phase              string  `json:"phase"`
	Role               string  `json:"role"`
	HDFSTxID           int64   `json:"hdfsTxId"`
	HMSEventID         int64   `json:"hmsEventId"`
	MetadataLagSeconds float64 `json:"metadataLagSeconds"`
	MaxMetadataLagSecs float64 `json:"maxMetadataLagSeconds"`
	// CaughtUp: both streams are live and the metadata stream is within its
	// allowed lag. It says nothing about any single dataset.
	CaughtUp bool   `json:"caughtUp"`
	Detail   string `json:"detail,omitempty"`
}

// Blocker is one reason a dataset is not ready, with what to do about it.
type Blocker struct {
	Condition string `json:"condition"`
	Reason    string `json:"reason"`
	Action    string `json:"action"`
}

// WaivedBlocker is a blocker an active waiver covers. It is listed, not
// hidden.
type WaivedBlocker struct {
	Blocker
	Waiver Waiver `json:"waiver"`
}

// EventSummary is one skipped event type in a dataset, with its last
// occurrence.
type EventSummary struct {
	EventType   string    `json:"eventType"`
	Count       uint64    `json:"count"`
	LastEventID int64     `json:"lastEventId"`
	LastEventAt time.Time `json:"lastEventAt"`
	LastObject  string    `json:"lastObject"`
	Tolerated   bool      `json:"tolerated,omitempty"`
}

// ExcludedItem is one table (or database) withheld from DR.
type ExcludedItem struct {
	Object      string    `json:"object"`
	Reason      string    `json:"reason"`
	Count       uint64    `json:"count,omitempty"`
	LastEventID int64     `json:"lastEventId,omitempty"`
	LastEventAt time.Time `json:"lastEventAt,omitzero"`
}

// AuthorizationStatus is what the operator last stated about the dataset's
// authorization policies on DR.
type AuthorizationStatus struct {
	Required bool         `json:"required"`
	Status   string       `json:"status"`
	Latest   *Attestation `json:"latest,omitempty"`
}

// RequirementsView is a dataset's declared requirements as reported.
type RequirementsView struct {
	Reconciliation           bool     `json:"reconciliation"`
	ReconciliationMaxAge     string   `json:"reconciliationMaxAge,omitempty"`
	AuthorizationAttestation bool     `json:"authorizationAttestation"`
	AuthorizationMaxAge      string   `json:"authorizationMaxAge,omitempty"`
	ToleratedEventTypes      []string `json:"toleratedEventTypes,omitempty"`
}

// DatasetReport is one dataset's recovery readiness.
type DatasetReport struct {
	Name           string           `json:"name"`
	Database       string           `json:"database"`
	Tables         []string         `json:"tables,omitempty"`
	Ready          bool             `json:"ready"`
	Requirements   RequirementsView `json:"requirements"`
	Blockers       []Blocker        `json:"blockers,omitempty"`
	Waived         []WaivedBlocker  `json:"waived,omitempty"`
	Unsupported    []EventSummary   `json:"unsupportedEvents,omitempty"`
	Excluded       []ExcludedItem   `json:"excluded,omitempty"`
	Reconciliation *Reconciliation  `json:"reconciliation,omitempty"`
	// Inventory is the primary's view of the dataset this report was built
	// from: the tables it covers and which are Hive ACID tables.
	Inventory     *Inventory          `json:"inventory,omitempty"`
	Authorization AuthorizationStatus `json:"authorization"`
	Waivers       []Waiver            `json:"waivers,omitempty"`
}

// NoDatasetsReason is the verdict's reason when no dataset is declared.
const NoDatasetsReason = "no datasets declared: nothing under artio.dr.readiness.datasets, so no dataset's " +
	"readiness can be judged (`artio-drd readiness check --allow-empty` gates on the stream alone)"

// Report is the recovery-readiness report: the stream, then every declared
// dataset.
type Report struct {
	GeneratedAt time.Time `json:"generatedAt"`
	Ready       bool      `json:"ready"`
	// NoDatasets is set when none is declared; Ready is then false.
	NoDatasets bool            `json:"noDatasets,omitempty"`
	Reasons    []string        `json:"reasons,omitempty"`
	Stream     Stream          `json:"stream"`
	Datasets   []DatasetReport `json:"datasets"`
	// Proxy is the proxy the daemon's HTTP clients go through, as
	// scheme://host:port with any credentials replaced by REDACTED
	// ("https:<a> http:<b>" when HTTPS_PROXY and HTTP_PROXY differ), or
	// null for direct connections.
	// The proxy chooses the address each proxied connection reaches; TLS is
	// still verified against the destination.
	Proxy *string `json:"proxy"`
}

// Dataset returns the named dataset's report.
func (report Report) Dataset(name string) (DatasetReport, bool) {
	for _, dataset := range report.Datasets {
		if dataset.Name == name {
			return dataset, true
		}
	}
	return DatasetReport{}, false
}

// InScope reports whether the replication filter admits a metastore object,
// in the filter's /db[/table] namespace. Nil admits everything.
type InScope func(database, table string) bool

// Evaluate computes the report. It is a pure function of its inputs, so the
// daemon, the admin endpoint and the command line reach the same verdict
// from the same records.
func Evaluate(datasets []Dataset, state State, stream Stream, inScope InScope, now time.Time) Report {
	report := Report{GeneratedAt: now.UTC(), Stream: stream, Ready: true}
	if !stream.CaughtUp {
		report.Ready = false
		detail := stream.Detail
		if detail == "" {
			detail = "phase " + stream.Phase
		}
		report.Reasons = append(report.Reasons, "replication stream is not caught up: "+detail)
	}
	if len(datasets) == 0 {
		// Nothing declared is nothing judged, never "ready": a promotion
		// gate that passes on an empty requirement set passes on a config
		// mistake. `readiness check --allow-empty` accepts it explicitly.
		report.Ready = false
		report.NoDatasets = true
		report.Reasons = append(report.Reasons, NoDatasetsReason)
	}
	for _, dataset := range datasets {
		datasetReport := evaluateDataset(dataset, state, inScope, now)
		// Every declared dataset gates the verdict: a blocked dataset on the
		// page with READY beneath it is a promotion onto a DR site that cannot
		// serve it. To promote without one, waive its blockers (recorded, with
		// who and why) or gate on the datasets named with `readiness check
		// --dataset`.
		if !datasetReport.Ready {
			report.Ready = false
			report.Reasons = append(report.Reasons, fmt.Sprintf(
				"dataset %s is not ready: %s", dataset.Name, datasetReport.Blockers[0].Reason))
		}
		report.Datasets = append(report.Datasets, datasetReport)
	}
	return report
}

func evaluateDataset(dataset Dataset, state State, inScope InScope, now time.Time) DatasetReport {
	report := DatasetReport{
		Name:     dataset.Name,
		Database: dataset.Database,
		Tables:   dataset.Tables,
		Requirements: RequirementsView{
			Reconciliation:           dataset.Require.Reconciliation,
			AuthorizationAttestation: dataset.Require.AuthorizationAttestation,
			ToleratedEventTypes:      dataset.Require.ToleratedEventTypes,
		},
	}
	if dataset.Require.ReconciliationMaxAge > 0 {
		report.Requirements.ReconciliationMaxAge = dataset.Require.ReconciliationMaxAge.String()
	}
	if dataset.Require.AuthorizationMaxAge > 0 {
		report.Requirements.AuthorizationMaxAge = dataset.Require.AuthorizationMaxAge.String()
	}
	var waivers []Waiver
	for _, waiver := range state.Waivers {
		if waiver.Dataset == dataset.Name {
			waivers = append(waivers, waiver)
		}
	}
	report.Waivers = waivers
	block := func(blocker Blocker, covered func(Waiver) bool) {
		var refused []string
		for _, waiver := range waivers {
			if waiver.Condition != blocker.Condition {
				continue
			}
			if waiver.RevokedAt == nil && futureDated(waiver.At, now) {
				// Never silently ignored: a waiver dated ahead is named, with
				// why it does not count.
				refused = append(refused, fmt.Sprintf("waiver %s by %s is dated %s, in the future beyond the "+
					"allowed clock skew of %s, and is refused as invalid", waiver.ID, waiver.By,
					waiver.At.UTC().Format(time.RFC3339), MaxClockSkew))
				continue
			}
			if waiver.Active(now) && covered(waiver) {
				report.Waived = append(report.Waived, WaivedBlocker{Blocker: blocker, Waiver: waiver})
				return
			}
		}
		if len(refused) > 0 {
			blocker.Reason += "; " + strings.Join(refused, "; ")
		}
		report.Blockers = append(report.Blockers, blocker)
	}

	// The primary's table inventory. Without one nothing below can rule out
	// a table outside the replication filter or a Hive ACID table that
	// existed before replication began, so the dataset is not ready.
	if inventory, ok := state.Inventories[dataset.Name]; ok {
		inventory := inventory
		report.Inventory = &inventory
	}
	if report.Inventory == nil || report.Inventory.Error != "" {
		why := "no inventory was taken"
		if report.Inventory != nil {
			why = report.Inventory.Error
		}
		block(Blocker{
			Condition: ConditionInventory,
			Reason: "the dataset's tables on the primary metastore could not be listed (" + why + "), so a " +
				"table outside the replication filter, or a Hive ACID table that existed before replication " +
				"began, cannot be ruled out",
			Action: "configure artio.dr.primary.hms and make sure the daemon can reach and read it",
		}, func(Waiver) bool { return false })
	}

	// Skipped events, by type.
	byType := map[string]*EventSummary{}
	for _, record := range state.Skipped.Unsupported {
		if !dataset.Covers(record.Database, record.Table) {
			continue
		}
		summary, ok := byType[record.EventType]
		if !ok {
			summary = &EventSummary{EventType: record.EventType, Tolerated: dataset.tolerates(record.EventType)}
			byType[record.EventType] = summary
		}
		summary.Count += record.Count
		if record.LastEventID > summary.LastEventID {
			summary.LastEventID, summary.LastEventAt, summary.LastObject =
				record.LastEventID, record.LastEventAt, record.LastObject
		}
	}
	for _, summary := range byType {
		report.Unsupported = append(report.Unsupported, *summary)
	}
	sort.Slice(report.Unsupported, func(i, j int) bool {
		return report.Unsupported[i].EventType < report.Unsupported[j].EventType
	})
	for _, summary := range report.Unsupported {
		if summary.Tolerated {
			continue
		}
		through := summary.LastEventID
		block(Blocker{
			Condition: ConditionUnsupportedPrefix + summary.EventType,
			Reason: fmt.Sprintf("%d %s event(s) were skipped, not replayed — the last, event %d on %s at %s — "+
				"so the DR metastore lacks those changes", summary.Count, summary.EventType,
				summary.LastEventID, summary.LastObject, summary.LastEventAt.UTC().Format(time.RFC3339)),
			Action: fmt.Sprintf("apply the %s changes to the DR metastore by hand, or confirm the dataset does "+
				"not need them, then record it with `artio-drd readiness waive <config> --dataset %s "+
				"--condition %s%s --by <who> --reason <why>`; if this dataset never needs %s, list it under "+
				"require.toleratedEventTypes", summary.EventType, dataset.Name, ConditionUnsupportedPrefix,
				summary.EventType, summary.EventType),
		}, func(waiver Waiver) bool {
			return waiver.ThroughEventID != nil && *waiver.ThroughEventID >= through
		})
	}

	// Excluded tables: recorded from events, and the dataset's own database or
	// literal tables when the replication filter leaves them out.
	report.Excluded = ExcludedItems(dataset, state, inScope)
	if len(report.Excluded) > 0 {
		objects := make([]string, 0, len(report.Excluded))
		for _, item := range report.Excluded {
			objects = append(objects, item.Object+" ("+item.Reason+")")
		}
		// A waiver covers the tables excluded when it was given; one excluded
		// since is a new absence and blocks again.
		coveredBy := func(waiver Waiver) bool {
			for _, item := range report.Excluded {
				if !contains(waiver.Items, item.Object) {
					return false
				}
			}
			return true
		}
		block(Blocker{
			Condition: ConditionExcluded,
			Reason:    "excluded from replication, so DR does not hold them: " + strings.Join(objects, ", "),
			Action: fmt.Sprintf("bring them into scope (widen artio.dr.filter, or convert a Hive ACID table to "+
				"an external or Iceberg table), or accept their absence with `artio-drd readiness waive "+
				"<config> --dataset %s --condition %s --by <who> --reason <why>`", dataset.Name, ConditionExcluded),
		}, coveredBy)
	}

	// Reconciliation.
	if result, ok := state.Reconciliations[dataset.Name]; ok {
		result := result
		report.Reconciliation = &result
	}
	reconcileAction := fmt.Sprintf("run `artio-drd readiness reconcile <config> --dataset %s`", dataset.Name)
	// A reconciliation waiver covers the run on record when it was given
	// (or the absence of one), and no later run.
	currentRun := RecordKey(report.Reconciliation)
	reconcileCovered := func(waiver Waiver) bool {
		return waiver.ReconciliationID != nil && *waiver.ReconciliationID == currentRun
	}
	switch result := report.Reconciliation; {
	case result != nil && result.Unreadable != "":
		// Nothing on record can be trusted, not even the tables it skipped,
		// so no waiver covers it: only a new reconciliation does.
		block(Blocker{Condition: ConditionReconciliation, Reason: result.Unreadable,
			Action: reconcileAction}, func(Waiver) bool { return false })
	case result != nil && !result.Passed:
		reason := "the latest reconciliation, at " + result.At.UTC().Format(time.RFC3339) + ", failed"
		if result.Error != "" {
			reason += ": " + result.Error
		} else if len(result.Mismatches) > 0 {
			first := result.Mismatches[0]
			reason += fmt.Sprintf(" with %d mismatch(es), first %s %s: primary %s, DR %s",
				result.MismatchCount, first.Object, first.Check, first.Primary, first.DR)
		}
		block(Blocker{Condition: ConditionReconciliation, Reason: reason,
			Action: "resolve the listed mismatches (or wait for replication to settle), then " + reconcileAction},
			reconcileCovered)
	case dataset.Require.Reconciliation && result != nil && futureDated(result.At, now):
		block(Blocker{Condition: ConditionReconciliation,
			Reason: fmt.Sprintf("the latest reconciliation (%s) is dated %s, in the future beyond the allowed "+
				"clock skew of %s, and is refused as invalid", RecordKey(result),
				result.At.UTC().Format(time.RFC3339), MaxClockSkew),
			Action: reconcileAction}, func(Waiver) bool { return false })
	case dataset.Require.Reconciliation && result == nil:
		block(Blocker{Condition: ConditionReconciliation,
			Reason: "the dataset requires a reconciliation and none has been recorded",
			Action: reconcileAction}, reconcileCovered)
	case dataset.Require.Reconciliation && dataset.Require.ReconciliationMaxAge > 0 &&
		now.Sub(result.At) > dataset.Require.ReconciliationMaxAge:
		block(Blocker{Condition: ConditionReconciliation,
			Reason: fmt.Sprintf("the latest passing reconciliation, at %s, is older than the required %s",
				result.At.UTC().Format(time.RFC3339), dataset.Require.ReconciliationMaxAge),
			Action: reconcileAction}, reconcileCovered)
	}

	// Authorization, as attested.
	report.Authorization = AuthorizationStatus{Required: dataset.Require.AuthorizationAttestation, Status: "not-attested"}
	if history := state.Attestations[dataset.Name]; len(history) > 0 {
		latest := history[0]
		report.Authorization.Latest = &latest
		report.Authorization.Status = latest.Status
	}
	attestAction := fmt.Sprintf("restore the dataset's Ranger (or Sentry) policies on the DR site with Ranger's "+
		"own export and import, then record it with `artio-drd readiness attest <config> --dataset %s "+
		"--status %s --by <who> --note <what was restored>`", dataset.Name, AuthorizationRestored)
	// An authorization waiver covers the attestation on record when it was
	// given (or the absence of one), and no later attestation.
	currentAttestation := AttestationKey(report.Authorization.Latest)
	attestCovered := func(waiver Waiver) bool {
		return waiver.AttestationID != nil && *waiver.AttestationID == currentAttestation
	}
	if dataset.Require.AuthorizationAttestation {
		latest := report.Authorization.Latest
		switch {
		case latest == nil:
			block(Blocker{Condition: ConditionAuthorization,
				Reason: "the dataset requires an authorization restore attestation and none has been recorded",
				Action: attestAction}, attestCovered)
		case futureDated(latest.At, now):
			// Read as given it would satisfy any maximum age until the clock
			// caught up with it. No waiver covers it: attest again.
			block(Blocker{Condition: ConditionAuthorization,
				Reason: fmt.Sprintf("attestation %s by %s is dated %s, in the future beyond the allowed clock "+
					"skew of %s, and is refused as invalid", AttestationKey(latest), latest.By,
					latest.At.UTC().Format(time.RFC3339), MaxClockSkew),
				Action: attestAction}, func(Waiver) bool { return false })
		case latest.Status != AuthorizationRestored:
			block(Blocker{Condition: ConditionAuthorization,
				Reason: fmt.Sprintf("%s attested at %s that authorization is %s: %s", latest.By,
					latest.At.UTC().Format(time.RFC3339), latest.Status, latest.Note),
				Action: attestAction}, attestCovered)
		case dataset.Require.AuthorizationMaxAge > 0 && now.Sub(latest.At) > dataset.Require.AuthorizationMaxAge:
			block(Blocker{Condition: ConditionAuthorization,
				Reason: fmt.Sprintf("the latest attestation, at %s, is older than the required %s",
					latest.At.UTC().Format(time.RFC3339), dataset.Require.AuthorizationMaxAge),
				Action: attestAction}, attestCovered)
		}
	}

	report.Ready = len(report.Blockers) == 0
	return report
}

// ExcludedItems lists what is withheld from DR for a dataset.
func ExcludedItems(dataset Dataset, state State, inScope InScope) []ExcludedItem {
	var items []ExcludedItem
	seen := map[string]bool{}
	for _, record := range state.Skipped.Excluded {
		if !dataset.Covers(record.Database, record.Table) {
			continue
		}
		object := record.Database
		if record.Table != "" {
			object += "." + record.Table
		}
		seen[object] = true
		items = append(items, ExcludedItem{Object: object, Reason: describeReason(record.Reason),
			Count: record.Count, LastEventID: record.LastEventID, LastEventAt: record.LastEventAt})
	}
	// Tables the latest reconciliation found on the primary and did not
	// compare. A Hive ACID table that existed before replication started
	// produces no event, so this is where it shows: DR does not hold it, and
	// a reconciliation that merely skipped it must not make the dataset
	// ready.
	if result, ok := state.Reconciliations[dataset.Name]; ok {
		for _, skipped := range result.Skipped {
			object := strings.ToLower(skipped.Object)
			if seen[object] {
				continue
			}
			seen[object] = true
			items = append(items, ExcludedItem{Object: object,
				Reason: describeReason(skipped.Reason) + ", found by the reconciliation at " +
					result.At.UTC().Format(time.RFC3339)})
		}
	}
	database := strings.ToLower(dataset.Database)
	// The primary's inventory: every table the dataset covers, its globs
	// expanded, checked exactly as a named table is. A Hive ACID table shows
	// here at the first check, before any reconciliation.
	inventory, inventoried := state.Inventories[dataset.Name]
	inventoried = inventoried && inventory.Error == ""
	if inventoried {
		taken := inventory.At.UTC().Format(time.RFC3339)
		for _, table := range inventory.ACID {
			object := database + "." + table
			if seen[object] {
				continue
			}
			seen[object] = true
			items = append(items, ExcludedItem{Object: object,
				Reason: describeReason(ReasonACID) + ", found on the primary at " + taken})
		}
	}
	if inScope != nil {
		if !inScope(database, "") && !seen[database] {
			items = append(items, ExcludedItem{Object: database, Reason: describeReason(ReasonOutOfScope)})
		} else {
			var tables []string
			for _, table := range dataset.Tables {
				if !strings.ContainsAny(table, "*?[") {
					tables = append(tables, strings.ToLower(table))
				}
			}
			if inventoried {
				tables = append(tables, inventory.Tables...)
			}
			for _, table := range tables {
				object := database + "." + table
				if !seen[object] && !inScope(database, table) {
					seen[object] = true
					items = append(items, ExcludedItem{Object: object, Reason: describeReason(ReasonOutOfScope)})
				}
			}
		}
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Object < items[j].Object })
	return items
}

func describeReason(reason string) string {
	switch reason {
	case ReasonACID:
		return "Hive ACID table"
	case ReasonOutOfScope:
		return "outside the replication filter"
	case ReasonDroppedDuringReconcile:
		return "dropped on the primary while reconciliation ran, so not compared"
	default:
		return reason
	}
}

// RecordKey identifies a reconciliation run for a waiver pin: its ID, or for
// a record written before runs had IDs, its time. "" means none on record.
func RecordKey(result *Reconciliation) string {
	switch {
	case result == nil:
		return ""
	case result.ID != "":
		return result.ID
	default:
		return "at:" + result.At.UTC().Format(time.RFC3339Nano)
	}
}

// AttestationKey identifies an attestation for a waiver pin, as RecordKey
// does a reconciliation.
func AttestationKey(attestation *Attestation) string {
	switch {
	case attestation == nil:
		return ""
	case attestation.ID != "":
		return attestation.ID
	default:
		return "at:" + attestation.At.UTC().Format(time.RFC3339Nano)
	}
}

func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}

// Service builds the report on demand for the admin endpoint and the metrics,
// caching it briefly so a scrape of every per-dataset series reads the store
// once.
type Service struct {
	Datasets []Dataset
	Store    Store
	Stream   func() Stream
	InScope  InScope
	// Primary is the primary metastore every dataset's tables are listed
	// from (Inventory). Nil leaves every dataset not ready.
	Primary Metastore
	// InventoryFor reuses an inventory for this long; zero takes a new one
	// with every report. InventoryTimeout bounds one listing (default 30 s).
	InventoryFor     time.Duration
	InventoryTimeout time.Duration
	Now              func() time.Time
	CacheFor         time.Duration
	// Proxy is recorded in every report (Report.Proxy).
	Proxy *string

	mu          sync.Mutex
	cached      Report
	cachedAt    time.Time
	err         error
	inventories map[string]Inventory
	inventoryAt time.Time
}

// inventoriesLocked returns the primary's inventory of every dataset, taking
// a new one when the last is older than InventoryFor — or, when a listing
// failed, older than failedInventoryRetry, so an unreachable metastore is
// neither hammered on every scrape nor left blocking for long once back.
func (service *Service) inventoriesLocked(current time.Time) map[string]Inventory {
	reuseFor := service.InventoryFor
	for _, inventory := range service.inventories {
		if inventory.Error != "" && reuseFor > failedInventoryRetry {
			reuseFor = failedInventoryRetry
		}
	}
	if service.inventories != nil && current.Sub(service.inventoryAt) < reuseFor {
		return service.inventories
	}
	timeout := service.InventoryTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	service.inventories = TakeInventories(ctx, service.Primary, service.Datasets, current)
	service.inventoryAt = current
	return service.inventories
}

// failedInventoryRetry bounds how long a failed inventory is reused.
const failedInventoryRetry = 10 * time.Second

// Report returns the current report.
func (service *Service) Report() (Report, error) {
	now := time.Now
	if service.Now != nil {
		now = service.Now
	}
	current := now()
	service.mu.Lock()
	defer service.mu.Unlock()
	if !service.cachedAt.IsZero() && current.Sub(service.cachedAt) < service.CacheFor {
		return service.cached, service.err
	}
	state, err := LoadState(service.Store)
	stream := Stream{}
	if service.Stream != nil {
		stream = service.Stream()
	}
	if err != nil {
		service.cached, service.err = Report{GeneratedAt: current.UTC(), Stream: stream}, err
	} else {
		state.Inventories = service.inventoriesLocked(current)
		service.cached, service.err = Evaluate(service.Datasets, state, stream, service.InScope, current), nil
	}
	service.cached.Proxy = service.Proxy
	service.cachedAt = current
	return service.cached, service.err
}
