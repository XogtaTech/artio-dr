// Package acid keeps Hive ACID (transactional) tables out of replication.
//
// A file-level copy cannot carry Hive's transaction state — open
// transactions, write IDs, compaction — so a DR copy of a transactional table
// can be inconsistent in ways nothing downstream will notice. Both streams
// therefore skip these tables: the metadata stream when an event's table
// object says transactional=true, and the file stream when a path lies under
// such a table's location or inside one of the base_/delta_/delete_delta_
// directories only ACID tables write.
//
// One Guard is shared by both streams, so a table the metadata stream learns
// is transactional — including one converted by ALTER TABLE — stops being
// copied on the data plane from then on.
package acid

import (
	"encoding/json"
	"log"
	"path"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
)

// acidDirectory matches the directory names Hive's AcidUtils writes inside a
// transactional table or partition: base_<writeId>[_v<visibilityTxnId>],
// delta_<min>_<max>[_<stmtId>][_v<visibilityTxnId>] and the same for
// delete_delta_. A non-transactional table never produces them.
var acidDirectory = regexp.MustCompile(`^(base_\d+|delta_\d+_\d+(_\d+)?|delete_delta_\d+_\d+(_\d+)?)(_v\d+)?$`)

// Guard records ACID tables and answers whether a metastore object or a file
// belongs to one. The zero value is ready to use; a nil *Guard excludes
// nothing.
type Guard struct {
	// Logf receives the one-per-table warning. Defaults to log.Printf.
	Logf func(format string, args ...any)

	mu        sync.Mutex
	tables    map[string]string // "db.table" -> why it is excluded
	locations map[string]string // cluster-local table location -> "db.table"
	warned    map[string]bool   // tables and ACID directories already reported

	metadataEvents atomic.Uint64
	files          atomic.Uint64
}

// Table is the part of a metastore table object the guard needs.
type Table struct {
	Database      string
	Name          string
	Location      string
	Transactional bool
	// Properties names the parameter that made it transactional, for the log.
	Properties string
}

// MarkTable records db.table as excluded and reports it once.
func (guard *Guard) MarkTable(database, table, location, reason string) {
	if guard == nil {
		return
	}
	key := tableKey(database, table)
	guard.mu.Lock()
	if guard.tables == nil {
		guard.tables = map[string]string{}
		guard.locations = map[string]string{}
		guard.warned = map[string]bool{}
	}
	guard.tables[key] = reason
	if local := clusterLocal(location); local != "" && local != "/" {
		guard.locations[strings.TrimSuffix(local, "/")] = key
	}
	first := !guard.warned[key]
	guard.warned[key] = true
	guard.mu.Unlock()
	if first {
		guard.logf("artio-dr: WARNING Hive ACID table %s is EXCLUDED from replication (%s): "+
			"a file copy cannot carry Hive transaction state, so its metadata is not replayed "+
			"and its files are not copied from now on. Convert it to an external or Iceberg "+
			"table, or keep it out of the replication filter.", key, reason)
	}
}

// Excluded reports whether db.table has been recorded as an ACID table.
func (guard *Guard) Excluded(database, table string) bool {
	if guard == nil {
		return false
	}
	guard.mu.Lock()
	defer guard.mu.Unlock()
	_, ok := guard.tables[tableKey(database, table)]
	return ok
}

// SkipMetadataEvent counts one metastore event withheld from replay.
func (guard *Guard) SkipMetadataEvent() {
	if guard != nil {
		guard.metadataEvents.Add(1)
	}
}

// SkipPath reports whether a file-stream path belongs to an ACID table, and
// if so counts it and reports the table (or ACID directory) once.
func (guard *Guard) SkipPath(filePath string) bool {
	if guard == nil || filePath == "" {
		return false
	}
	local := clusterLocal(filePath)
	owner, reason := guard.owner(local)
	if owner == "" {
		return false
	}
	guard.files.Add(1)
	guard.mu.Lock()
	if guard.warned == nil {
		guard.warned = map[string]bool{}
	}
	first := !guard.warned[owner]
	guard.warned[owner] = true
	guard.mu.Unlock()
	if first {
		guard.logf("artio-dr: WARNING Hive ACID table at %s is EXCLUDED from replication (%s): "+
			"its files are not copied. A file copy cannot carry Hive transaction state.", owner, reason)
	}
	return true
}

// owner names the table a path is excluded under, or "" when it is not.
func (guard *Guard) owner(local string) (string, string) {
	guard.mu.Lock()
	for location, table := range guard.locations {
		if local == location || strings.HasPrefix(local, location+"/") {
			guard.mu.Unlock()
			return table, "table is transactional"
		}
	}
	guard.mu.Unlock()
	segments := strings.Split(local, "/")
	for i, segment := range segments {
		if acidDirectory.MatchString(segment) {
			// Partition directories are stepped over so a partitioned table is
			// reported once, not once per partition.
			end := i
			for end > 0 && strings.Contains(segments[end-1], "=") {
				end--
			}
			directory := strings.Join(segments[:end], "/")
			if directory == "" {
				directory = "/"
			}
			return directory, "path holds the ACID directory " + segment
		}
	}
	return "", ""
}

// Tables lists the excluded tables, sorted, for the status endpoint.
func (guard *Guard) Tables() []string {
	if guard == nil {
		return nil
	}
	guard.mu.Lock()
	defer guard.mu.Unlock()
	out := make([]string, 0, len(guard.tables))
	for key := range guard.tables {
		out = append(out, key)
	}
	sort.Strings(out)
	return out
}

// MetadataEventsSkipped and FilesSkipped back the
// artio_dr_acid_skipped_total series.
func (guard *Guard) MetadataEventsSkipped() uint64 {
	if guard == nil {
		return 0
	}
	return guard.metadataEvents.Load()
}

func (guard *Guard) FilesSkipped() uint64 {
	if guard == nil {
		return 0
	}
	return guard.files.Load()
}

func (guard *Guard) logf(format string, args ...any) {
	if guard.Logf != nil {
		guard.Logf(format, args...)
		return
	}
	log.Printf(format, args...)
}

func tableKey(database, table string) string {
	return strings.ToLower(database) + "." + strings.ToLower(table)
}

// clusterLocal strips scheme and authority and cleans the path.
func clusterLocal(location string) string {
	location = strings.TrimSpace(location)
	if location == "" {
		return ""
	}
	if idx := strings.Index(location, "://"); idx >= 0 {
		rest := location[idx+3:]
		slash := strings.Index(rest, "/")
		if slash < 0 {
			return "/"
		}
		location = rest[slash:]
	}
	return path.Clean(location)
}

// TableFromEvent extracts the table object a metastore notification body
// carries, if any: tableObjAfterJson for ALTER_TABLE, tableObjJson otherwise.
// Hive embeds the object as a JSON string holding Thrift TJSON; some versions
// embed it directly. ok is false when the body carries no readable table.
func TableFromEvent(body string) (Table, bool) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(body), &fields); err != nil {
		return Table{}, false
	}
	for _, key := range []string{"tableObjAfterJson", "tableObjJson"} {
		raw, ok := fields[key]
		if !ok {
			continue
		}
		var inner string
		if err := json.Unmarshal(raw, &inner); err == nil {
			raw = json.RawMessage(inner)
		}
		if table, ok := parseTableTJSON(raw); ok {
			return table, true
		}
	}
	return Table{}, false
}

// parseTableTJSON reads the Table fields the guard needs from Thrift TJSON:
// 1 tableName, 2 dbName, 7 sd (whose field 2 is location), 9 parameters.
func parseTableTJSON(raw json.RawMessage) (Table, bool) {
	var fields map[string]map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return Table{}, false
	}
	var table Table
	_ = json.Unmarshal(fields["1"]["str"], &table.Name)
	_ = json.Unmarshal(fields["2"]["str"], &table.Database)
	if sd, ok := fields["7"]["rec"]; ok {
		var sdFields map[string]map[string]json.RawMessage
		if json.Unmarshal(sd, &sdFields) == nil {
			_ = json.Unmarshal(sdFields["2"]["str"], &table.Location)
		}
	}
	if params, ok := fields["9"]["map"]; ok {
		// ["str","str",<count>,{key:value,...}]
		var parts []json.RawMessage
		if json.Unmarshal(params, &parts) == nil && len(parts) == 4 {
			var values map[string]string
			if json.Unmarshal(parts[3], &values) == nil {
				for key, value := range values {
					if strings.EqualFold(key, "transactional") && strings.EqualFold(strings.TrimSpace(value), "true") {
						table.Transactional = true
						table.Properties = "transactional=true"
					}
				}
				for key, value := range values {
					if table.Transactional && strings.EqualFold(key, "transactional_properties") && value != "" {
						table.Properties += ", transactional_properties=" + value
					}
				}
			}
		}
	}
	return table, table.Name != "" || table.Transactional
}
