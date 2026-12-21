// Package readiness answers the question a replication watermark cannot: can
// the DR site serve this dataset if it is promoted now?
//
// A current watermark proves the notification stream has been read up to a
// point. It does not prove that every change in it reached the DR metastore:
// the Go tier skips metastore events it cannot replay (functions, constraints,
// column statistics, vendor events) and advances past them, withholds Hive ACID
// tables, and never touches authorization policies, which live in the
// customer's Ranger. Streaming is right to keep going past those; promotion is
// where they matter. This package records, per declared dataset, everything
// that stands between "caught up" and "ready": skipped events by type with
// their last occurrence, excluded tables, the latest reconciliation of DR
// against the primary, the operator's attestation that authorization was
// restored, and explicit waivers with who and why. Evaluate turns that record
// into a verdict with an actionable reason for every blocker.
package readiness

import (
	"path"
	"strings"
	"time"
)

// Dataset is one declared dataset: a database, optionally narrowed to tables,
// with the recovery requirements DR must meet before it can serve it.
type Dataset struct {
	Name     string
	Database string
	// Tables are globs on the table name (path.Match syntax). Empty means
	// every table in the database.
	Tables  []string
	Require Requirements
}

// Requirements are what a dataset declares it needs from the DR site. Skipped
// and excluded items always block, because each one is a change the DR site
// does not have; the rest are opt-in.
type Requirements struct {
	// Reconciliation requires a passing reconciliation of DR against the
	// primary. A failed one blocks whether required or not.
	Reconciliation bool `json:"reconciliation"`
	// ReconciliationMaxAge, when positive, makes an older passing result count
	// as missing.
	ReconciliationMaxAge time.Duration `json:"-"`
	// AuthorizationAttestation requires an operator's statement that the
	// dataset's authorization policies are restored on the DR site. DR does
	// not replicate Ranger; it records what the operator states.
	AuthorizationAttestation bool          `json:"authorizationAttestation"`
	AuthorizationMaxAge      time.Duration `json:"-"`
	// ToleratedEventTypes are metastore event types this dataset can do
	// without on DR (column statistics, say). Their skips are reported but do
	// not block.
	ToleratedEventTypes []string `json:"toleratedEventTypes,omitempty"`
}

// Covers reports whether an object belongs to the dataset. An event with no
// database (a catalog event) or no table (a function, a database change)
// covers every dataset it could affect, and the overflow table "*" covers
// every dataset on its database.
func (dataset Dataset) Covers(database, table string) bool {
	if database == "" {
		return true
	}
	if !strings.EqualFold(database, dataset.Database) {
		return false
	}
	if table == "" || table == "*" || len(dataset.Tables) == 0 {
		return true
	}
	for _, glob := range dataset.Tables {
		if matched, _ := path.Match(strings.ToLower(glob), strings.ToLower(table)); matched {
			return true
		}
	}
	return false
}

// tolerates reports whether the dataset declared it can do without an event
// type.
func (dataset Dataset) tolerates(eventType string) bool {
	for _, tolerated := range dataset.Require.ToleratedEventTypes {
		if strings.EqualFold(strings.TrimSpace(tolerated), eventType) {
			return true
		}
	}
	return false
}

// Skip reasons an Observation can carry.
const (
	// ReasonUnsupported is an in-scope event this tier cannot replay; the
	// stream moved past it, so the DR metastore lacks the change.
	ReasonUnsupported = "unsupported"
	// ReasonACID is an event about a Hive transactional table, withheld from
	// both planes.
	ReasonACID = "acid"
	// ReasonOutOfScope is an event the replication filter excludes, about an
	// object a declared dataset covers: the dataset and the filter disagree.
	ReasonOutOfScope = "out-of-scope"
)

// Observation is one metastore event the stream did not apply, as the
// metadata sink saw it.
type Observation struct {
	EventID   int64
	EventType string
	Database  string
	Table     string
	Partition string
	At        time.Time
	Reason    string
}

func (observation Observation) object() string {
	object := observation.Database
	if observation.Table != "" {
		object += "." + observation.Table
	}
	if observation.Partition != "" {
		object += "/" + observation.Partition
	}
	if object == "" {
		return "(catalog)"
	}
	return object
}

// UnsupportedRecord aggregates the skipped events of one type on one table
// (or one database, for database-level events).
type UnsupportedRecord struct {
	EventType    string    `json:"eventType"`
	Database     string    `json:"database"`
	Table        string    `json:"table,omitempty"`
	Count        uint64    `json:"count"`
	FirstEventID int64     `json:"firstEventId"`
	LastEventID  int64     `json:"lastEventId"`
	LastEventAt  time.Time `json:"lastEventAt"`
	LastObject   string    `json:"lastObject"`
}

// ExcludedRecord is one table withheld from DR, and why.
type ExcludedRecord struct {
	Database     string    `json:"database"`
	Table        string    `json:"table,omitempty"`
	Reason       string    `json:"reason"`
	Count        uint64    `json:"count"`
	FirstEventID int64     `json:"firstEventId"`
	LastEventID  int64     `json:"lastEventId"`
	LastEventAt  time.Time `json:"lastEventAt"`
}

// SkippedEvents is the persisted record of everything the metadata stream
// passed over for a declared dataset.
type SkippedEvents struct {
	Unsupported map[string]*UnsupportedRecord `json:"unsupported,omitempty"`
	Excluded    map[string]*ExcludedRecord    `json:"excluded,omitempty"`
}

// Authorization attestation statuses.
const (
	AuthorizationRestored    = "restored"
	AuthorizationNotRestored = "not-restored"
)

// Attestation is an operator's statement about a dataset's authorization
// policies on the DR site. Artio does not read or write Ranger; this is the
// record of what the operator said, who said it and when.
type Attestation struct {
	// ID identifies this attestation, so an authorization waiver can be
	// pinned to the one on record when it was given.
	ID        string    `json:"id,omitempty"`
	Dataset   string    `json:"dataset"`
	Status    string    `json:"status"`
	By        string    `json:"by"`
	Note      string    `json:"note"`
	Reference string    `json:"reference,omitempty"`
	At        time.Time `json:"at"`
}

// MaxClockSkew is how far into the future a recorded time may lie and still
// be accepted: the operator's host and the daemon's clocks may disagree by a
// little. A waiver, attestation or reconciliation dated further ahead is
// refused as invalid — read as given, it would waive today, or satisfy a
// maximum age, for as long as the clock takes to catch up with it.
const MaxClockSkew = 5 * time.Minute

// futureDated reports whether at lies beyond MaxClockSkew after now.
func futureDated(at, now time.Time) bool {
	return at.After(now.Add(MaxClockSkew))
}

// MaxWaiverLifetime bounds a waiver: every waiver expires, at most this long
// after it was given. A standing exception is a requirement that should be
// changed in the dataset's declaration, not waived for ever.
const MaxWaiverLifetime = 90 * 24 * time.Hour

// Waiver conditions. Unsupported events are waived per type, as
// "unsupported:<EVENT_TYPE>".
const (
	ConditionUnsupportedPrefix = "unsupported:"
	ConditionExcluded          = "excluded"
	ConditionReconciliation    = "reconciliation"
	ConditionAuthorization     = "authorization"
)

// Waiver records an operator's decision to promote a dataset despite one
// blocker. It never hides the blocker: the report lists it as waived, with the
// waiver beside it.
//
// Every waiver expires (MaxWaiverLifetime at most) and is pinned to what was
// on record when it was given, so it covers that and nothing later: skipped
// events up to ThroughEventID, the excluded tables in Items, the
// reconciliation run ReconciliationID, the attestation AttestationID.
type Waiver struct {
	ID        string     `json:"id"`
	Dataset   string     `json:"dataset"`
	Condition string     `json:"condition"`
	By        string     `json:"by"`
	Reason    string     `json:"reason"`
	At        time.Time  `json:"at"`
	ExpiresAt *time.Time `json:"expiresAt,omitempty"`
	// ThroughEventID pins an unsupported-event waiver to what was known when
	// it was given: a later event of the same type is a new missing change
	// and blocks again.
	ThroughEventID *int64 `json:"throughEventId,omitempty"`
	// Items pins an excluded waiver to the tables excluded when it was given:
	// a newly excluded table blocks again.
	Items []string `json:"items,omitempty"`
	// ReconciliationID pins a reconciliation waiver to the run on record when
	// it was given ("" when none was): a later run, passing or failing, is
	// judged on its own.
	ReconciliationID *string `json:"reconciliationId,omitempty"`
	// AttestationID pins an authorization waiver to the attestation on
	// record when it was given ("" when none was): a later attestation is
	// judged on its own.
	AttestationID *string    `json:"attestationId,omitempty"`
	RevokedAt     *time.Time `json:"revokedAt,omitempty"`
	RevokedBy     string     `json:"revokedBy,omitempty"`
	RevokeReason  string     `json:"revokeReason,omitempty"`
}

// Active reports whether the waiver applies at now. A waiver with no expiry,
// one longer than MaxWaiverLifetime, or one dated beyond MaxClockSkew in the
// future never applies: AddWaiver refuses all three, so such a record did not
// come from it.
func (waiver Waiver) Active(now time.Time) bool {
	if waiver.RevokedAt != nil || waiver.ExpiresAt == nil || futureDated(waiver.At, now) {
		return false
	}
	if waiver.ExpiresAt.Sub(waiver.At) > MaxWaiverLifetime {
		return false
	}
	return now.Before(*waiver.ExpiresAt)
}

// Mismatch is one difference reconciliation found between the primary and DR.
type Mismatch struct {
	Object  string `json:"object"`
	Check   string `json:"check"`
	Primary string `json:"primary"`
	DR      string `json:"dr"`
}

// Totals sums what reconciliation counted on each side.
type Totals struct {
	PrimaryTables     int64 `json:"primaryTables"`
	DRTables          int64 `json:"drTables"`
	PrimaryPartitions int64 `json:"primaryPartitions"`
	DRPartitions      int64 `json:"drPartitions"`
	PrimaryFiles      int64 `json:"primaryFiles"`
	DRFiles           int64 `json:"drFiles"`
	// FilesCompared counts the tables whose file counts were compared; a
	// table on storage DR cannot list is reported in Notes instead.
	FilesCompared int64 `json:"filesCompared"`
	// SnapshotsCompared counts Iceberg tables whose current snapshot IDs were
	// compared.
	SnapshotsCompared int64 `json:"snapshotsCompared"`
}

// SkippedTable is a table reconciliation found on the primary and did not
// compare: a Hive ACID table, one outside the replication filter, or one
// dropped while it ran. DR does not hold it, so it blocks readiness as an
// excluded table until it is brought into scope or waived.
type SkippedTable struct {
	Object string `json:"object"`
	Reason string `json:"reason"`
}

// ReasonDroppedDuringReconcile is the skip reason, beside ReasonACID and
// ReasonOutOfScope, for a table dropped on the primary while reconciliation
// ran.
const ReasonDroppedDuringReconcile = "dropped-during-reconciliation"

// Reconciliation is the result of comparing one dataset on DR with the
// primary. Passed says the tables it compared agree; the tables it skipped
// are in Skipped, and each blocks readiness on its own.
type Reconciliation struct {
	// ID identifies the run, so a reconciliation waiver can be pinned to it.
	ID             string         `json:"id,omitempty"`
	Dataset        string         `json:"dataset"`
	At             time.Time      `json:"at"`
	By             string         `json:"by"`
	Passed         bool           `json:"passed"`
	TablesCompared int            `json:"tablesCompared"`
	Totals         Totals         `json:"totals"`
	Mismatches     []Mismatch     `json:"mismatches,omitempty"`
	MismatchCount  int            `json:"mismatchCount"`
	Skipped        []SkippedTable `json:"skippedTables,omitempty"`
	Notes          []string       `json:"notes,omitempty"`
	Error          string         `json:"error,omitempty"`
	// Unreadable is set, never stored, when the record on file could not be
	// decoded in the current format; it says why and that a reconcile is
	// required. Such a record never passes and cannot be waived.
	Unreadable string `json:"-"`
}

// State is everything the verdict is computed from: the persisted records,
// and the primary's table inventory taken when the report is built.
type State struct {
	Skipped         SkippedEvents
	Attestations    map[string][]Attestation
	Waivers         []Waiver
	Reconciliations map[string]Reconciliation
	// Inventories holds, per dataset name, the primary's tables as listed for
	// this report. It is never persisted. A dataset with no inventory, or one
	// whose listing failed, is not ready: its excluded and Hive ACID tables
	// cannot be ruled out.
	Inventories map[string]Inventory
}
