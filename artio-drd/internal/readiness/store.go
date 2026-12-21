package readiness

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"time"
)

// Store holds the readiness documents. ZooKeeper implements it, beside the
// watermarks, so a standby daemon and an operator command read exactly what
// the active daemon wrote.
type Store interface {
	ReadDocument(name string) ([]byte, error)
	UpdateDocument(name string, update func(current []byte) ([]byte, error)) error
}

// Document names, under the daemon's ZooKeeper namespace. Each has one kind of
// writer — the daemon for skipped events, operator commands for the rest — so
// version conflicts are rare and retried when they happen.
const (
	DocSkipped         = "readiness/skipped"
	DocAttestations    = "readiness/attestations"
	DocWaivers         = "readiness/waivers"
	DocReconciliations = "readiness/reconciliations"
)

const (
	// attestationHistory bounds the attestations kept per dataset, newest
	// first; the latest is the one that counts.
	attestationHistory = 20
	// inactiveWaiverHistory bounds the expired and revoked waivers kept for
	// the record. Active waivers are never pruned.
	inactiveWaiverHistory = 200
)

type attestationsDoc struct {
	Datasets map[string][]Attestation `json:"datasets"`
}

type waiversDoc struct {
	Waivers []Waiver `json:"waivers"`
}

// decode reads a stored document strictly: a key the current format does not
// define, or anything after the document, is an error rather than a field
// silently dropped. A record written in an older shape (a renamed key, say)
// must never be read as if the key it lost had been empty.
func decode(payload []byte, into any) error {
	if len(payload) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		return err
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return errors.New("unexpected data after the document")
	}
	return nil
}

// ReconcileRequired is the reason a stored reconciliation record that cannot
// be read in the current format gives: the dataset is not ready until a new
// reconciliation replaces it.
const ReconcileRequired = "reconcile required"

// storedReconciliationsDoc is the reconciliations document with each record
// still raw, so a record that fails to decode is judged on its own (not
// ready, reconcile required) without hiding the others or blocking the
// reconciliation that replaces it.
type storedReconciliationsDoc struct {
	Datasets map[string]json.RawMessage `json:"datasets"`
}

// decodeReconciliations reads the reconciliations document. A record that
// fails strict decoding is kept as a failed reconciliation naming why and
// that a reconcile is required; it never passes.
func decodeReconciliations(payload []byte) (map[string]Reconciliation, error) {
	var document storedReconciliationsDoc
	if err := decode(payload, &document); err != nil {
		return nil, err
	}
	if len(document.Datasets) == 0 {
		return nil, nil
	}
	records := make(map[string]Reconciliation, len(document.Datasets))
	for dataset, raw := range document.Datasets {
		var record Reconciliation
		err := decode(raw, &record)
		if err == nil && record.Dataset != dataset {
			err = fmt.Errorf("the record is for dataset %q", record.Dataset)
		}
		if err != nil {
			reason := fmt.Sprintf("the stored reconciliation record cannot be read in the current format (%v); %s",
				err, ReconcileRequired)
			records[dataset] = Reconciliation{Dataset: dataset, Error: reason, Unreadable: reason}
			continue
		}
		records[dataset] = record
	}
	return records, nil
}

// LoadState reads every readiness document.
func LoadState(store Store) (State, error) {
	state := State{}
	var skipped SkippedEvents
	var attestations attestationsDoc
	var waivers waiversDoc
	for _, document := range []struct {
		name string
		into any
	}{
		{DocSkipped, &skipped},
		{DocAttestations, &attestations},
		{DocWaivers, &waivers},
	} {
		payload, err := store.ReadDocument(document.name)
		if err != nil {
			return State{}, err
		}
		if err := decode(payload, document.into); err != nil {
			return State{}, fmt.Errorf("decode %s: %w", document.name, err)
		}
	}
	payload, err := store.ReadDocument(DocReconciliations)
	if err != nil {
		return State{}, err
	}
	reconciliations, err := decodeReconciliations(payload)
	if err != nil {
		return State{}, fmt.Errorf("decode %s: %w", DocReconciliations, err)
	}
	state.Skipped = skipped
	state.Attestations = attestations.Datasets
	state.Waivers = waivers.Waivers
	state.Reconciliations = reconciliations
	return state, nil
}

// RecordAttestation appends an operator's authorization statement.
func RecordAttestation(store Store, attestation Attestation) error {
	switch attestation.Status {
	case AuthorizationRestored, AuthorizationNotRestored:
	default:
		return fmt.Errorf("attestation status must be %s or %s", AuthorizationRestored, AuthorizationNotRestored)
	}
	if strings.TrimSpace(attestation.Dataset) == "" || strings.TrimSpace(attestation.By) == "" ||
		strings.TrimSpace(attestation.Note) == "" {
		return errors.New("an attestation needs a dataset, who is attesting, and a note saying what was restored")
	}
	if attestation.At.IsZero() {
		return errors.New("an attestation needs the time it was given")
	}
	if err := notFutureDated("attestation", attestation.At); err != nil {
		return err
	}
	if attestation.ID == "" {
		id, err := newID()
		if err != nil {
			return err
		}
		attestation.ID = id
	}
	return store.UpdateDocument(DocAttestations, func(current []byte) ([]byte, error) {
		var document attestationsDoc
		if err := decode(current, &document); err != nil {
			return nil, err
		}
		if document.Datasets == nil {
			document.Datasets = map[string][]Attestation{}
		}
		history := append([]Attestation{attestation}, document.Datasets[attestation.Dataset]...)
		if len(history) > attestationHistory {
			history = history[:attestationHistory]
		}
		document.Datasets[attestation.Dataset] = history
		return json.Marshal(document)
	})
}

// AddWaiver records a waiver, assigning its ID, and returns it. A waiver
// must expire, within MaxWaiverLifetime, and must be pinned to what it
// covers: ThroughEventID for skipped events, Items for excluded tables,
// ReconciliationID for a reconciliation, AttestationID for authorization.
func AddWaiver(store Store, waiver Waiver) (Waiver, error) {
	if strings.TrimSpace(waiver.Dataset) == "" || strings.TrimSpace(waiver.By) == "" ||
		strings.TrimSpace(waiver.Reason) == "" {
		return Waiver{}, errors.New("a waiver needs a dataset, who is waiving, and why")
	}
	if err := ValidCondition(waiver.Condition); err != nil {
		return Waiver{}, err
	}
	if waiver.At.IsZero() {
		return Waiver{}, errors.New("a waiver needs the time it was given")
	}
	if err := notFutureDated("waiver", waiver.At); err != nil {
		return Waiver{}, err
	}
	if waiver.ExpiresAt == nil || !waiver.ExpiresAt.After(waiver.At) {
		return Waiver{}, fmt.Errorf("a waiver must expire: give it a lifetime of at most %s", MaxWaiverLifetime)
	}
	if waiver.ExpiresAt.Sub(waiver.At) > MaxWaiverLifetime {
		return Waiver{}, fmt.Errorf("a waiver may last at most %s (90 days); change the dataset's declared "+
			"requirements for a standing exception", MaxWaiverLifetime)
	}
	var pinned bool
	switch {
	case strings.HasPrefix(waiver.Condition, ConditionUnsupportedPrefix):
		pinned = waiver.ThroughEventID != nil
	case waiver.Condition == ConditionExcluded:
		pinned = len(waiver.Items) > 0
	case waiver.Condition == ConditionReconciliation:
		pinned = waiver.ReconciliationID != nil
	case waiver.Condition == ConditionAuthorization:
		pinned = waiver.AttestationID != nil
	}
	if !pinned {
		return Waiver{}, fmt.Errorf("a %s waiver must be pinned to what it covers "+
			"(the skipped events, excluded tables, reconciliation run or attestation on record)", waiver.Condition)
	}
	id, err := newID()
	if err != nil {
		return Waiver{}, err
	}
	waiver.ID = id
	err = store.UpdateDocument(DocWaivers, func(current []byte) ([]byte, error) {
		var document waiversDoc
		if err := decode(current, &document); err != nil {
			return nil, err
		}
		document.Waivers = pruneWaivers(append(document.Waivers, waiver), waiver.At)
		return json.Marshal(document)
	})
	return waiver, err
}

// RevokeWaiver withdraws a waiver, keeping it on record with who withdrew it
// and why.
func RevokeWaiver(store Store, id, by, reason string, at time.Time) error {
	if strings.TrimSpace(by) == "" || strings.TrimSpace(reason) == "" {
		return errors.New("revoking a waiver needs who is revoking it and why")
	}
	return store.UpdateDocument(DocWaivers, func(current []byte) ([]byte, error) {
		var document waiversDoc
		if err := decode(current, &document); err != nil {
			return nil, err
		}
		found := false
		for index := range document.Waivers {
			waiver := &document.Waivers[index]
			if waiver.ID != id {
				continue
			}
			if waiver.RevokedAt != nil {
				return nil, fmt.Errorf("waiver %s was already revoked", id)
			}
			revokedAt := at
			waiver.RevokedAt, waiver.RevokedBy, waiver.RevokeReason = &revokedAt, by, reason
			found = true
		}
		if !found {
			return nil, fmt.Errorf("no waiver %s", id)
		}
		return json.Marshal(document)
	})
}

// RecordReconciliation stores a dataset's latest reconciliation result,
// giving it an ID if it has none.
func RecordReconciliation(store Store, result Reconciliation) error {
	if err := notFutureDated("reconciliation", result.At); err != nil {
		return err
	}
	if result.ID == "" {
		id, err := newID()
		if err != nil {
			return err
		}
		result.ID = id
	}
	record, err := json.Marshal(result)
	if err != nil {
		return err
	}
	// Other datasets' records are carried over as stored: one this release
	// cannot read stays unreadable (and not ready) until its own dataset is
	// reconciled, rather than being dropped or rewritten here.
	return store.UpdateDocument(DocReconciliations, func(current []byte) ([]byte, error) {
		var document storedReconciliationsDoc
		if err := decode(current, &document); err != nil {
			return nil, fmt.Errorf("decode %s: %w", DocReconciliations, err)
		}
		if document.Datasets == nil {
			document.Datasets = map[string]json.RawMessage{}
		}
		document.Datasets[result.Dataset] = record
		return json.Marshal(document)
	})
}

// notFutureDated refuses a record dated beyond MaxClockSkew after this
// host's clock: read as given it would apply, or count as fresh, before the
// time it claims.
func notFutureDated(kind string, at time.Time) error {
	now := time.Now()
	if futureDated(at, now) {
		return fmt.Errorf("the %s is dated %s, more than %s ahead of this host's clock (%s); "+
			"a record dated in the future is refused as invalid", kind, at.UTC().Format(time.RFC3339),
			MaxClockSkew, now.UTC().Format(time.RFC3339))
	}
	return nil
}

// ValidCondition checks a waiver condition's spelling.
func ValidCondition(condition string) error {
	switch condition {
	case ConditionExcluded, ConditionReconciliation, ConditionAuthorization:
		return nil
	}
	if eventType, ok := strings.CutPrefix(condition, ConditionUnsupportedPrefix); ok && eventType != "" &&
		eventType == strings.ToUpper(eventType) {
		return nil
	}
	return fmt.Errorf("waiver condition must be %s<EVENT_TYPE>, %s, %s or %s, not %q",
		ConditionUnsupportedPrefix, ConditionExcluded, ConditionReconciliation, ConditionAuthorization, condition)
}

// pruneWaivers keeps every active waiver and the most recent inactive ones.
func pruneWaivers(waivers []Waiver, now time.Time) []Waiver {
	var active, inactive []Waiver
	for _, waiver := range waivers {
		if waiver.Active(now) {
			active = append(active, waiver)
		} else {
			inactive = append(inactive, waiver)
		}
	}
	if len(inactive) > inactiveWaiverHistory {
		sort.SliceStable(inactive, func(i, j int) bool { return inactive[i].At.After(inactive[j].At) })
		inactive = inactive[:inactiveWaiverHistory]
	}
	kept := append(active, inactive...)
	sort.SliceStable(kept, func(i, j int) bool { return kept[i].At.Before(kept[j].At) })
	return kept
}

func newID() (string, error) {
	raw := make([]byte, 8)
	if _, err := rand.Read(raw); err != nil {
		return "", fmt.Errorf("generate an ID: %w", err)
	}
	return hex.EncodeToString(raw), nil
}

// MemoryStore is an in-process Store for tests and dry runs.
type MemoryStore struct {
	mu        sync.Mutex
	Documents map[string][]byte
}

func (store *MemoryStore) ReadDocument(name string) ([]byte, error) {
	store.mu.Lock()
	defer store.mu.Unlock()
	return store.Documents[name], nil
}

func (store *MemoryStore) UpdateDocument(name string, update func([]byte) ([]byte, error)) error {
	store.mu.Lock()
	defer store.mu.Unlock()
	next, err := update(store.Documents[name])
	if err != nil {
		return err
	}
	if store.Documents == nil {
		store.Documents = map[string][]byte{}
	}
	store.Documents[name] = next
	return nil
}
