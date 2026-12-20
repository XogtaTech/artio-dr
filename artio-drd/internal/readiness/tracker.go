package readiness

import (
	"encoding/json"
	"strings"
	"sync"
	"time"
)

// defaultMaxRecords bounds each half of the skipped-events document. A
// ZooKeeper node holds at most 1 MB; past the bound, a table's records fold
// into its database's "*" record, which covers every dataset on that database
// — a coarser record that still blocks, never a dropped one.
const defaultMaxRecords = 2000

// Tracker records the events the metadata stream passed over for declared
// datasets, and persists them before the stream's checkpoint moves past them.
//
// Observe is called from the metadata sink for every event it does not apply;
// Flush is called before each HMS checkpoint. That order is the point: once
// the watermark has advanced, the event is never read again, so a record
// still in memory when the process dies would be lost for good and the
// dataset would look ready.
type Tracker struct {
	Datasets   []Dataset
	Store      Store
	MaxRecords int

	mu      sync.Mutex
	pending map[string]*pendingRecord
}

type pendingRecord struct {
	unsupported bool
	eventType   string
	database    string
	table       string
	reason      string
	eventIDs    []int64
	lastAt      time.Time
	lastObject  string
}

// Observe records one skipped event if any declared dataset covers it.
func (tracker *Tracker) Observe(observation Observation) {
	if !tracker.relevant(observation) {
		return
	}
	database := strings.ToLower(observation.Database)
	table := strings.ToLower(observation.Table)
	record := &pendingRecord{
		unsupported: observation.Reason == ReasonUnsupported,
		eventType:   observation.EventType,
		database:    database,
		table:       table,
		reason:      observation.Reason,
	}
	key := recordKey(record)

	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	if tracker.pending == nil {
		tracker.pending = map[string]*pendingRecord{}
	}
	if existing, ok := tracker.pending[key]; ok {
		record = existing
	} else {
		tracker.pending[key] = record
	}
	// A batch that failed before its checkpoint is read again; an event
	// already noted must not be counted twice.
	if n := len(record.eventIDs); n > 0 && observation.EventID <= record.eventIDs[n-1] {
		return
	}
	record.eventIDs = append(record.eventIDs, observation.EventID)
	record.lastAt = observation.At
	record.lastObject = observation.object()
}

func (tracker *Tracker) relevant(observation Observation) bool {
	for _, dataset := range tracker.Datasets {
		if dataset.Covers(observation.Database, observation.Table) {
			return true
		}
	}
	return false
}

func recordKey(record *pendingRecord) string {
	if record.unsupported {
		return "u|" + record.eventType + "|" + record.database + "|" + record.table
	}
	return "x|" + record.reason + "|" + record.database + "|" + record.table
}

// tableOfKey returns the table a record key names: the record's own, or "*"
// once it has folded into its database's overflow record.
func tableOfKey(key string) string { return key[strings.LastIndex(key, "|")+1:] }

// Flush merges what Observe noted into the persisted document. It is safe to
// call when nothing is pending, and safe to repeat after a failure: an event
// the document already holds is not counted again.
func (tracker *Tracker) Flush() error {
	tracker.mu.Lock()
	pending := tracker.pending
	tracker.pending = nil
	tracker.mu.Unlock()
	if len(pending) == 0 {
		return nil
	}
	maxRecords := tracker.MaxRecords
	if maxRecords <= 0 {
		maxRecords = defaultMaxRecords
	}
	err := tracker.Store.UpdateDocument(DocSkipped, func(current []byte) ([]byte, error) {
		var document SkippedEvents
		if err := decode(current, &document); err != nil {
			return nil, err
		}
		if document.Unsupported == nil {
			document.Unsupported = map[string]*UnsupportedRecord{}
		}
		if document.Excluded == nil {
			document.Excluded = map[string]*ExcludedRecord{}
		}
		for _, record := range pending {
			if record.unsupported {
				mergeUnsupported(document.Unsupported, record, maxRecords)
			} else {
				mergeExcluded(document.Excluded, record, maxRecords)
			}
		}
		return json.Marshal(document)
	})
	if err != nil {
		// Put the records back for the next attempt, behind anything noted
		// since.
		tracker.mu.Lock()
		if tracker.pending == nil {
			tracker.pending = pending
		} else {
			for key, record := range pending {
				if later, ok := tracker.pending[key]; ok {
					record.eventIDs = append(record.eventIDs, later.eventIDs...)
					record.lastAt, record.lastObject = later.lastAt, later.lastObject
				}
				tracker.pending[key] = record
			}
		}
		tracker.mu.Unlock()
	}
	return err
}

func mergeUnsupported(records map[string]*UnsupportedRecord, pending *pendingRecord, maxRecords int) {
	key := recordKey(pending)
	current, ok := records[key]
	if !ok {
		if len(records) >= maxRecords {
			folded := *pending
			folded.table = "*"
			key = recordKey(&folded)
		}
		current, ok = records[key]
		if !ok {
			current = &UnsupportedRecord{EventType: pending.eventType, Database: pending.database,
				Table: tableOfKey(key)}
			records[key] = current
		}
	}
	added := false
	for _, id := range pending.eventIDs {
		if id <= current.LastEventID {
			continue
		}
		if current.FirstEventID == 0 {
			current.FirstEventID = id
		}
		current.Count++
		current.LastEventID = id
		added = true
	}
	if added {
		current.LastEventAt = pending.lastAt
		current.LastObject = pending.lastObject
	}
}

func mergeExcluded(records map[string]*ExcludedRecord, pending *pendingRecord, maxRecords int) {
	key := recordKey(pending)
	current, ok := records[key]
	if !ok {
		if len(records) >= maxRecords {
			folded := *pending
			folded.table = "*"
			key = recordKey(&folded)
		}
		current, ok = records[key]
		if !ok {
			current = &ExcludedRecord{Database: pending.database, Reason: pending.reason,
				Table: tableOfKey(key)}
			records[key] = current
		}
	}
	added := false
	for _, id := range pending.eventIDs {
		if id <= current.LastEventID {
			continue
		}
		if current.FirstEventID == 0 {
			current.FirstEventID = id
		}
		current.Count++
		current.LastEventID = id
		added = true
	}
	if added {
		current.LastEventAt = pending.lastAt
	}
}
