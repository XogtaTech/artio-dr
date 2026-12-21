package icebergrepl

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// A Unity Catalog managed table, as the catalog answers for one: the location
// is the metadata subtree, write.data.path is the table directory, and the
// way in is the SAS in the reply rather than anything the config named.
const unityTable = `{
  "metadata-location": "abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/_iceberg/metadata/00001-a.gz.metadata.json",
  "metadata": {
    "format-version": 2,
    "table-uuid": "t1",
    "location": "abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/_iceberg",
    "current-schema-id": 0,
    "current-snapshot-id": -1,
    "schemas": [{"type":"struct","schema-id":0,"fields":[
      {"id":1,"name":"branch_code","required":false,"type":"string"},
      {"id":2,"name":"business_date","required":true,"type":"date"}]}],
    "properties": {
      "write.data.path": "abfss://uc@acct.dfs.core.windows.net/ws/tables/t1",
      "write.metadata.path": "abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/_iceberg/metadata"
    },
    "snapshots": []
  },
  "config": {"adls.sas-token.acct.dfs.core.windows.net": "sv=2020-02-10&sig=redacted"}
}`

func loadedTable(t *testing.T, body string) *iceberg.LoadedTable {
	t.Helper()
	var reply struct {
		MetadataLocation string            `json:"metadata-location"`
		Metadata         json.RawMessage   `json:"metadata"`
		Config           map[string]string `json:"config"`
	}
	if err := json.Unmarshal([]byte(body), &reply); err != nil {
		t.Fatal(err)
	}
	meta, err := iceberg.ParseMetadata(reply.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	return &iceberg.LoadedTable{MetadataLocation: reply.MetadataLocation, Metadata: meta, Config: reply.Config}
}

// The table says where its files go, and the two directories are not the
// same one: metadata under the location, data under write.data.path, which
// is the location's parent. A commit naming data under the metadata subtree
// is refused, so following the location alone would put every file somewhere
// the catalog would not have it.
func TestPlacementFollowsTheTablesOwnPaths(t *testing.T) {
	p, err := placementOf(loadedTable(t, unityTable))
	if err != nil {
		t.Fatalf("placementOf: %v", err)
	}
	if want := "abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/_iceberg/metadata"; p.MetadataDir != want {
		t.Fatalf("metadata directory %q, want %q", p.MetadataDir, want)
	}
	if want := "abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/data"; p.DataDir != want {
		t.Fatalf("data directory %q, want %q", p.DataDir, want)
	}
	if p.Store == nil || p.Bucket != "uc@acct.dfs.core.windows.net" {
		t.Fatalf("the catalog's own credentials were not taken up: store %v bucket %q", p.Store != nil, p.Bucket)
	}
}

// A table that says nothing extra keeps the Iceberg defaults under its
// location, and a catalog that vends no credentials leaves the configured
// store to reach it.
func TestPlacementDefaultsToTheLocation(t *testing.T) {
	p, err := placementOf(loadedTable(t, `{"metadata":{"format-version":2,"location":"gs://lake/warehouse/ns/t",
	  "current-schema-id":0,"current-snapshot-id":-1,"schemas":[],"properties":{}}}`))
	if err != nil {
		t.Fatalf("placementOf: %v", err)
	}
	if p.MetadataDir != "gs://lake/warehouse/ns/t/metadata" || p.DataDir != "gs://lake/warehouse/ns/t/data" {
		t.Fatalf("directories %q and %q", p.MetadataDir, p.DataDir)
	}
	if p.Store != nil || p.Bucket != "" {
		t.Fatal("a catalog that vended nothing produced a store")
	}
}

const glueSourceMetadata = `{
  "format-version": 2,
  "table-uuid": "s1",
  "location": "s3://lake/artio_demo.db/branch",
  "current-schema-id": 1,
  "current-snapshot-id": 7,
  "default-spec-id": 0,
  "default-sort-order-id": 0,
  "partition-specs": [{"spec-id":0,"fields":[{"source-id":15,"field-id":1000,"name":"business_date","transform":"identity"}]}],
  "sort-orders": [{"order-id":0,"fields":[]}],
  "schemas": [
    {"type":"struct","schema-id":0,"fields":[{"id":1,"name":"branch_code","required":false,"type":"string"}]},
    {"type":"struct","schema-id":1,"fields":[
      {"id":1,"name":"branch_code","required":false,"type":"string"},
      {"id":15,"name":"business_date","required":true,"type":"date"}]}],
  "properties": {
    "schema.name-mapping.default": "[{\"names\":[\"branch_code\"],\"field-id\":1}]",
    "write.parquet.compression-codec": "gzip"
  },
  "snapshots": []
}`

// The request that makes the replica carries the source's shape and none of
// its properties — the name mapping above all, which Unity Catalog refuses
// outright and which a replica whose files carry field ids does not need.
func TestCreateRequestSendsTheShapeAndNoProperties(t *testing.T) {
	src, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	request, err := createRequest("branch", src)
	if err != nil {
		t.Fatalf("createRequest: %v", err)
	}
	if _, has := request["properties"]; has {
		t.Fatalf("the create request carries properties: %v", request["properties"])
	}
	body, _ := json.Marshal(request)
	if strings.Contains(string(body), nameMappingProp) {
		t.Fatalf("the create request carries the name mapping: %s", body)
	}
	schema, _ := request["schema"].(map[string]any)
	fields, _ := schema["fields"].([]any)
	if len(fields) != 2 {
		t.Fatalf("the current schema did not travel: %v", schema)
	}
	spec, _ := request["partition-spec"].(map[string]any)
	if spec == nil || spec["spec-id"] != float64(0) {
		t.Fatalf("the partition spec did not travel: %v", request["partition-spec"])
	}
	// An empty sort order is the absence of one, and the catalog answers that
	// for itself.
	if _, has := request["write-order"]; has {
		t.Fatalf("an empty sort order travelled: %v", request["write-order"])
	}
}

// A snapshot's schema is found in the replica by what the schema says, not by
// the number the source filed it under: the catalog assigns its own, and here
// it has assigned them in the opposite order.
func TestSchemasAreMappedByWhatTheySay(t *testing.T) {
	src, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	target, err := iceberg.ParseMetadata([]byte(`{"format-version":2,"location":"abfss://x/y","current-schema-id":0,
	  "current-snapshot-id":-1,"snapshots":[],"schemas":[
	    {"type":"struct","schema-id":0,"fields":[
	      {"id":1,"name":"branch_code","required":false,"type":"string"},
	      {"id":15,"name":"business_date","required":true,"type":"date"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	ids, missing, err := mapSchemas(src, target, map[int]bool{0: true, 1: true})
	if err != nil {
		t.Fatalf("mapSchemas: %v", err)
	}
	if ids[1] != 0 {
		t.Fatalf("the source's schema 1 maps to %d, want the replica's 0", ids[1])
	}
	if len(missing) != 1 {
		t.Fatalf("%d schemas missing, want the source's schema 0", len(missing))
	}
	if !strings.Contains(string(missing[0]), `"schema-id":0`) && !strings.Contains(string(missing[0]), `"schema-id": 0`) {
		t.Fatalf("the missing schema is not the source's 0: %s", missing[0])
	}
}

// Which of the source's columns hold strings, over every schema it has had:
// a bound belongs to the schema its file was written under, and a date's
// four little-endian bytes are not a string bound to be repaired.
func TestSourceStringColumnsCoverEverySchema(t *testing.T) {
	src, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	cols, err := sourceStringColumns(src)
	if err != nil {
		t.Fatalf("sourceStringColumns: %v", err)
	}
	if !cols[1] || cols[15] || len(cols) != 1 {
		t.Fatalf("string columns %v, want only field 1", cols)
	}
}

// A catalog that lists the calls it serves and does not list register is a
// catalog that places its own tables; one that lists nothing is left alone.
func TestPlacesFollowsTheAdvertisedEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config string
		places bool
	}{
		{"unity lists everything but register", `{"overrides":{"prefix":"catalogs/c"},"endpoints":[
		  "GET /v1/{prefix}/namespaces","POST /v1/{prefix}/namespaces/{namespace}/tables"]}`, true},
		{"a server that lists register", `{"endpoints":[
		  "POST /v1/{prefix}/namespaces/{namespace}/register"]}`, false},
		{"a server that lists nothing", `{"defaults":{}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.HasPrefix(r.URL.Path, "/v1/config") {
					t.Errorf("unexpected call %s %s", r.Method, r.URL.Path)
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.config)) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter.no-direct-write-to-responsewriter -- test only; a fake server in httptest
			}))
			defer srv.Close()
			side := &restSide{cat: &iceberg.RESTCatalog{URI: srv.URL}}
			places, err := side.Places(context.Background())
			if err != nil {
				t.Fatalf("Places: %v", err)
			}
			if places != tc.places {
				t.Fatalf("Places is %v, want %v", places, tc.places)
			}
		})
	}
}

// Two rules and no more: the source's metadata subtree becomes the replica's,
// wherever the catalog put that, and everything else the table names — its
// data files, and the landed files outside its directory that a manifest
// points at — keeps its key beneath the replica's data directory.
func TestPlacedReplicaSendsMetadataAndDataToDifferentDirectories(t *testing.T) {
	src, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	p, err := placementOf(loadedTable(t, unityTable))
	if err != nil {
		t.Fatal(err)
	}
	r := &Replicator{}
	from := &sourceSide{bucket: "lake", scheme: "s3"}
	rep, err := r.placedReplica(from, src, p, true)
	if err != nil {
		t.Fatalf("placedReplica: %v", err)
	}
	for _, tc := range []struct{ from, want string }{
		{"s3://lake/artio_demo.db/branch/metadata/00004-x.metadata.json",
			"abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/_iceberg/metadata/00004-x.metadata.json"},
		{"s3://lake/artio_demo.db/branch/metadata/snap-1-0-m.avro",
			"abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/_iceberg/metadata/snap-1-0-m.avro"},
		// A landed file outside the table's own directory, which is where a
		// Glue lake's data actually lives.
		{"s3://lake/landed/branch/branch-lookup.parquet",
			"abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/data/landed/branch/branch-lookup.parquet"},
		// And one inside it, which must not land under the metadata subtree.
		{"s3://lake/artio_demo.db/branch/data/00000-0-a.parquet",
			"abfss://uc@acct.dfs.core.windows.net/ws/tables/t1/data/artio_demo.db/branch/data/00000-0-a.parquet"},
	} {
		if got, err := rep.rw.Apply(tc.from); err != nil || got != tc.want {
			t.Fatalf("%s\n  became %s\n  want   %s", tc.from, got, tc.want)
		}
	}
	// The replica has no name mapping, so its data files can only be named by
	// the ids it gives its columns.
	if rep.fieldIDs["branch_code"] != 1 || rep.fieldIDs["business_date"] != 2 {
		t.Fatalf("field ids %v", rep.fieldIDs)
	}
	if !rep.stringColumns[1] || rep.stringColumns[15] {
		t.Fatalf("string columns %v", rep.stringColumns)
	}
}

// A replica whose catalog does keep a name mapping needs no ids stamped into
// its files: the mapping names their columns, which is how every catalog but
// Unity has always read them.
func TestPlacedReplicaWithANameMappingStampsNothing(t *testing.T) {
	src, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	withMapping := strings.Replace(unityTable, `"properties": {`,
		`"properties": {"schema.name-mapping.default": "[{\"names\":[\"branch_code\"],\"field-id\":1}]",`, 1)
	p, err := placementOf(loadedTable(t, withMapping))
	if err != nil {
		t.Fatal(err)
	}
	rep, err := (&Replicator{}).placedReplica(&sourceSide{bucket: "lake", scheme: "s3"}, src, p, true)
	if err != nil {
		t.Fatalf("placedReplica: %v", err)
	}
	if rep.fieldIDs != nil {
		t.Fatalf("a replica with a name mapping asked for field ids: %v", rep.fieldIDs)
	}
}

// A source whose snapshots carry row-level deletes needs a replica that
// admits them: Iceberg has allowed delete files since v2, and a catalog that
// places its own tables may want more (Unity answers "Iceberg delete files
// are not supported with format version < 3"). A source that has never had
// one says nothing and takes whatever the catalog makes.
func TestReplicaFormatVersionFollowsTheSourcesDeleteFiles(t *testing.T) {
	plain, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	if v := replicaFormatVersion(plain); v != 0 {
		t.Fatalf("a source with no delete files asked for format version %d, want the catalog's own", v)
	}
	request, err := createRequest("branch", plain)
	if err != nil {
		t.Fatal(err)
	}
	if _, has := request["properties"]; has {
		t.Fatalf("a source with no delete files sent properties: %v", request["properties"])
	}
	withDeletes, err := iceberg.ParseMetadata([]byte(strings.Replace(glueSourceMetadata,
		`"snapshots": []`,
		`"snapshots": [{"snapshot-id":1,"sequence-number":1,"timestamp-ms":1,"manifest-list":"s3://lake/m.avro",
		  "summary":{"operation":"delete","added-equality-delete-files":"1","total-delete-files":"1"}}]`, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if v := replicaFormatVersion(withDeletes); v != deleteFilesFormatVersion {
		t.Fatalf("a source with delete files asked for format version %d, want %d", v, deleteFilesFormatVersion)
	}
	request, err = createRequest("customer_dim", withDeletes)
	if err != nil {
		t.Fatal(err)
	}
	props, _ := request["properties"].(map[string]string)
	if props[formatVersionProp] != "3" {
		t.Fatalf("the create request asks for %v", request["properties"])
	}
	// And nothing else rides along with it.
	if len(props) != 1 {
		t.Fatalf("the create request carries more than the format version: %v", props)
	}
}

// A position delete file's columns are file_path and pos, whose ids the
// specification reserves; an equality delete file's are the table's own,
// because it names the rows it closes by their values.
func TestDeleteFilesAreNamedByTheRightIDs(t *testing.T) {
	rep := &replica{fieldIDs: map[string]int{"customer_id": 1, "is_current": 2}}
	if got := rep.idsFor(iceberg.DataFile{Content: 0}); got["customer_id"] != 1 {
		t.Fatalf("a data file: %v", got)
	}
	if got := rep.idsFor(iceberg.DataFile{Content: 2}); got["customer_id"] != 1 {
		t.Fatalf("an equality delete file: %v", got)
	}
	got := rep.idsFor(iceberg.DataFile{Content: 1})
	if got["file_path"] != iceberg.DeleteFilePathFieldID || got["pos"] != iceberg.DeletePosFieldID {
		t.Fatalf("a position delete file: %v", got)
	}
	if _, has := got["customer_id"]; has {
		t.Fatalf("a position delete file was offered the table's columns: %v", got)
	}
	// A replica that names its columns some other way stamps nothing at all.
	none := &replica{}
	for _, content := range []int{0, 1, 2} {
		if none.idsFor(iceberg.DataFile{Content: content}) != nil {
			t.Fatalf("a replica with a name mapping asked to stamp content %d", content)
		}
	}
}

// Row ids are handed out once. A manifest the snapshot adds takes a range as
// wide as the rows it adds; one carried over from an earlier snapshot keeps
// the range it was given then, so the same file means the same rows in every
// snapshot that names it.
func TestRowIDsAreHandedOutOncePerManifest(t *testing.T) {
	rep := &replica{rowLineage: true, manifestRowID: map[string]int64{}, rowRanges: map[int64]RowRange{}}
	first := []iceberg.ManifestFile{{Path: "s3://lake/m1.avro", AddedSnapshotID: 1, AddedRows: 60}}
	ids := rep.assignRowIDs(iceberg.Snapshot{ID: 1}, first)
	if ids["s3://lake/m1.avro"] != 0 || rep.rowRanges[1] != (RowRange{First: 0, Added: 60}) {
		t.Fatalf("first snapshot: ids %v range %+v", ids, rep.rowRanges[1])
	}
	// The next snapshot carries that manifest and adds one of its own.
	second := []iceberg.ManifestFile{
		{Path: "s3://lake/m1.avro", AddedSnapshotID: 1, AddedRows: 60},
		{Path: "s3://lake/m2.avro", AddedSnapshotID: 2, AddedRows: 40},
	}
	ids = rep.assignRowIDs(iceberg.Snapshot{ID: 2}, second)
	if ids["s3://lake/m1.avro"] != 0 {
		t.Fatalf("a carried-over manifest was moved to %d", ids["s3://lake/m1.avro"])
	}
	if ids["s3://lake/m2.avro"] != 60 {
		t.Fatalf("the new manifest begins at %d, want 60", ids["s3://lake/m2.avro"])
	}
	if rep.rowRanges[2] != (RowRange{First: 60, Added: 40}) {
		t.Fatalf("second snapshot claims %+v", rep.rowRanges[2])
	}
	// What the snapshots claim and what the manifests were given are the same
	// arithmetic: nothing overlaps and nothing is skipped.
	if rep.nextRowID != 100 {
		t.Fatalf("the replica's next row id is %d, want 100", rep.nextRowID)
	}
}

// A replica below format version 3 counts no rows at all, and nothing about
// its manifests changes.
func TestNoRowLineageBelowVersionThree(t *testing.T) {
	src, err := iceberg.ParseMetadata([]byte(glueSourceMetadata))
	if err != nil {
		t.Fatal(err)
	}
	p, err := placementOf(loadedTable(t, unityTable))
	if err != nil {
		t.Fatal(err)
	}
	rep, err := (&Replicator{}).placedReplica(&sourceSide{bucket: "lake", scheme: "s3"}, src, p, true)
	if err != nil {
		t.Fatal(err)
	}
	if rep.rowLineage || rep.rowRanges != nil {
		t.Fatalf("a version %d replica counts rows", p.Meta.FormatVersion)
	}
}
