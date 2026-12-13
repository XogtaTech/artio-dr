package acid

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// tableBody builds a notification body the way Hive writes one: the table
// object is Thrift TJSON, embedded as a JSON string under key.
func tableBody(t *testing.T, key, database, table, location string, params map[string]string) string {
	t.Helper()
	encodedParams, _ := json.Marshal(params)
	object := fmt.Sprintf(`{"1":{"str":%q},"2":{"str":%q},"7":{"rec":{"2":{"str":%q}}},"9":{"map":["str","str",%d,%s]},"12":{"str":"MANAGED_TABLE"}}`,
		table, database, location, len(params), encodedParams)
	body, _ := json.Marshal(map[string]string{key: object})
	return string(body)
}

func TestTableFromEventDetectsTransactionalTables(t *testing.T) {
	cases := []struct {
		name   string
		params map[string]string
		want   bool
	}{
		{"full ACID", map[string]string{"transactional": "true"}, true},
		{"insert-only", map[string]string{"transactional": "TRUE", "transactional_properties": "insert_only"}, true},
		{"external", map[string]string{"EXTERNAL": "TRUE"}, false},
		{"explicitly not", map[string]string{"transactional": "false"}, false},
	}
	for _, c := range cases {
		body := tableBody(t, "tableObjJson", "sales", "orders", "hdfs://nn:8020/warehouse/sales.db/orders", c.params)
		table, ok := TableFromEvent(body)
		if !ok {
			t.Fatalf("%s: no table read from %s", c.name, body)
		}
		if table.Transactional != c.want {
			t.Fatalf("%s: transactional = %v, want %v", c.name, table.Transactional, c.want)
		}
		if table.Database != "sales" || table.Name != "orders" || table.Location != "hdfs://nn:8020/warehouse/sales.db/orders" {
			t.Fatalf("%s: table = %+v", c.name, table)
		}
	}
	if table, _ := TableFromEvent(tableBody(t, "tableObjJson", "s", "o", "/w", map[string]string{
		"transactional": "true", "transactional_properties": "insert_only"})); !strings.Contains(table.Properties, "insert_only") {
		t.Fatalf("properties = %q, want insert_only named", table.Properties)
	}
}

// ALTER_TABLE carries before and after images; the after one decides.
func TestTableFromEventPrefersTheAlterPostImage(t *testing.T) {
	before := tableBody(t, "tableObjBeforeJson", "s", "o", "/w/o", map[string]string{})
	after := tableBody(t, "tableObjAfterJson", "s", "o", "/w/o", map[string]string{"transactional": "true"})
	var merged map[string]string
	var a map[string]string
	_ = json.Unmarshal([]byte(before), &merged)
	_ = json.Unmarshal([]byte(after), &a)
	for k, v := range a {
		merged[k] = v
	}
	body, _ := json.Marshal(merged)
	table, ok := TableFromEvent(string(body))
	if !ok || !table.Transactional {
		t.Fatalf("table = %+v ok=%v, want transactional from the after image", table, ok)
	}
}

func TestTableFromEventIgnoresBodiesWithoutATable(t *testing.T) {
	for _, body := range []string{`{"db":"sales"}`, `not json`, ``} {
		if _, ok := TableFromEvent(body); ok {
			t.Fatalf("body %q yielded a table", body)
		}
	}
}

func TestGuardExcludesFilesUnderAMarkedTable(t *testing.T) {
	var logged []string
	guard := &Guard{Logf: func(format string, args ...any) { logged = append(logged, fmt.Sprintf(format, args...)) }}
	guard.MarkTable("Sales", "Orders", "hdfs://nn:8020/warehouse/sales.db/orders", "transactional=true")
	guard.MarkTable("sales", "orders", "hdfs://nn:8020/warehouse/sales.db/orders", "transactional=true")

	if !guard.Excluded("sales", "orders") {
		t.Fatal("table not recorded")
	}
	if len(logged) != 1 || !strings.Contains(logged[0], "sales.orders") {
		t.Fatalf("logged = %v, want one warning naming the table", logged)
	}
	for _, p := range []string{
		"/warehouse/sales.db/orders/000000_0",
		"hdfs://nn:8020/warehouse/sales.db/orders/dt=1/000000_0",
		"/warehouse/sales.db/orders",
	} {
		if !guard.SkipPath(p) {
			t.Fatalf("%s not excluded", p)
		}
	}
	if guard.SkipPath("/warehouse/sales.db/orders_archive/f") {
		t.Fatal("a sibling sharing the prefix was excluded")
	}
	if guard.FilesSkipped() != 3 {
		t.Fatalf("files skipped = %d", guard.FilesSkipped())
	}
	if got := guard.Tables(); len(got) != 1 || got[0] != "sales.orders" {
		t.Fatalf("tables = %v", got)
	}
}

// A table nobody has seen an event for is still recognised by the directories
// only ACID tables write, and reported once per table rather than per file or
// per partition.
func TestGuardRecognisesACIDDirectoriesWithoutMetadata(t *testing.T) {
	warnings := 0
	guard := &Guard{Logf: func(string, ...any) { warnings++ }}
	excluded := []string{
		"/warehouse/db/t/base_0000005/bucket_00000",
		"/warehouse/db/t/base_0000005_v0000012/bucket_00000",
		"/warehouse/db/t/delta_0000001_0000001_0000/bucket_00000",
		"/warehouse/db/t/delta_0000002_0000002/_orc_acid_version",
		"/warehouse/db/t/dt=2026-01-01/delete_delta_0000003_0000003_0000/bucket_00000",
		"/warehouse/db/t/dt=2026-01-02/region=eu/delta_0000004_0000004_0000",
	}
	for _, p := range excluded {
		if !guard.SkipPath(p) {
			t.Fatalf("%s not excluded", p)
		}
	}
	if warnings != 1 {
		t.Fatalf("warnings = %d, want one for /warehouse/db/t", warnings)
	}
	for _, p := range []string{
		"/warehouse/db/t2/part-00000.parquet",
		"/warehouse/db/delta_lake/_delta_log/00000.json",
		"/warehouse/db/t2/basement_1/f",
		"/warehouse/db/t2/delta_x_1/f",
	} {
		if guard.SkipPath(p) {
			t.Fatalf("%s wrongly excluded", p)
		}
	}
}

func TestNilGuardExcludesNothing(t *testing.T) {
	var guard *Guard
	if guard.SkipPath("/w/t/delta_1_1/f") || guard.Excluded("a", "b") || guard.Tables() != nil {
		t.Fatal("nil guard excluded something")
	}
	guard.MarkTable("a", "b", "/x", "")
	guard.SkipMetadataEvent()
}
