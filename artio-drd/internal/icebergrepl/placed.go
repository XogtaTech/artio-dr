package icebergrepl

// A target catalog that owns its tables.
//
// Everything the replicator did until now assumed the same shape of catalog:
// the replicator picks where a table's files go, writes a metadata file
// beside them, and hands the catalog that file to register. Glue works that
// way, and so does every Iceberg REST server that serves the register call.
//
// Databricks Unity Catalog does not. A managed table there is the catalog's
// own: it assigns the storage, it writes the metadata, and it does not serve
// the register endpoint at all — it lists the calls it serves in its config
// response, and that one is absent. A replica has to be created through the
// catalog from the source table's schema, and then everything else follows
// from what the table says about itself:
//
//   - where its files go, which is not one directory. The table's location is
//     its metadata subtree; write.data.path is the table directory, and a
//     commit naming data files under the metadata subtree is refused.
//   - how to reach that storage, which is not the way the catalog was reached.
//     Unity's managed container is closed to the principal that holds the
//     catalog credential; the load response carries a short-lived SAS scoped
//     to the table's own directory, and that is the only way in.
//   - whether its data files have to carry Iceberg field ids, which is what
//     having no name mapping means. Nothing else can name their columns.
//
// None of those is asked as "is this Databricks". They are asked of the
// catalog and of the table, so a second catalog of the same shape needs no
// second case, and a catalog of the old shape — Glue, BigLake, Polaris, plain
// REST — never enters here at all.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// Placement is where a replica's files go and how to reach them.
type Placement struct {
	// MetadataDir holds the metadata files, the manifest lists and the
	// manifests; DataDir holds the data files. They are usually siblings and
	// on Unity they are not: the metadata subtree sits inside the table
	// directory the data files must be written under.
	MetadataDir string
	DataDir     string
	// Store and Bucket reach that storage with the credentials the catalog
	// vended, when it vended any; nil means the configured store reaches it.
	Store  Store
	Bucket string
	// Meta is the replica as the catalog holds it — the schema whose field
	// ids the data files must carry, and the properties that say whether
	// they must carry them at all.
	Meta *iceberg.TableMetadata
}

// PlacingCatalog is a target catalog that places its own tables.
type PlacingCatalog interface {
	// Places reports whether a replica has to be created through this
	// catalog rather than registered from a metadata file.
	Places(ctx context.Context) (bool, error)
	// Place returns where the replica goes, creating it from the source
	// table's schema when the catalog does not hold it yet.
	Place(ctx context.Context, namespace, table string, src *iceberg.TableMetadata) (p *Placement, created bool, err error)
	// CommitPlaced moves the replica on by the pending snapshots.
	CommitPlaced(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, rows map[int64]RowRange) error
}

// Vended is a table's storage as its catalog hands it over: the way in, and
// what the locations in that table look like.
type Vended struct {
	Store  Store
	Bucket string
	Scheme string
}

// VendingCatalog is a catalog that hands out the credentials for a table's
// storage. Either side may be one: a table read out of Unity Catalog is
// reached the same way a table written into it is.
type VendingCatalog interface {
	Vend(ctx context.Context, namespace, table string) (*Vended, error)
}

// nameMappingProp is the property that names a data file's columns when the
// file carries no Iceberg field ids of its own. A table without it, on a
// catalog that will not accept it, can only be read through the ids.
const nameMappingProp = "schema.name-mapping.default"

// dataPathProp is the table's own answer to where its data files live, which
// need not be under its location.
const dataPathProp = "write.data.path"

// metadataPathProp is the same for its metadata.
const metadataPathProp = "write.metadata.path"

// sourceTimestampKey carries, in a replicated snapshot's summary, the moment
// the source made it, for the replicas whose catalog would not take a
// snapshot stamped before the table it is being added to.
const sourceTimestampKey = "artio-dr.source-timestamp-ms"

// Places answers from the catalog's own list of the calls it serves.
func (r *restSide) Places(ctx context.Context) (bool, error) {
	registers, err := r.cat.RegistersTables(ctx)
	return !registers, err
}

// Place finds the replica, or makes it.
func (r *restSide) Place(ctx context.Context, namespace, table string, src *iceberg.TableMetadata) (*Placement, bool, error) {
	loaded, err := r.cat.LoadTable(ctx, namespace, table)
	switch {
	case err == nil:
		p, perr := placementOf(loaded)
		return p, false, perr
	case !errors.Is(err, iceberg.ErrNotFound):
		return nil, false, err
	}
	if err := r.cat.EnsureNamespace(ctx, namespace); err != nil {
		return nil, false, err
	}
	request, err := createRequest(table, src)
	if err != nil {
		return nil, false, err
	}
	created, err := r.cat.CreateTable(ctx, namespace, request)
	if err != nil {
		return nil, false, fmt.Errorf("create %s.%s: %w", namespace, table, err)
	}
	p, err := placementOf(created)
	return p, true, err
}

// createRequest is the source table's shape, as a request to make a table of
// it: the current schema with its field ids, the partition spec and the sort
// order it is written in.
//
// No properties travel. The source's are about a lake this replica is not in
// — where its data goes, how its metadata is compressed, which columns its
// name mapping names — and the catalog that places this table has its own
// answers to all of them. The name mapping in particular is one a catalog
// that places tables may refuse outright (Unity Catalog does, on creation and
// on commit alike), and it would be answering a question that no longer
// arises: it names the columns of files that carry no field ids, and files
// pushed to a table with no mapping are given the table's ids on the way in.
func createRequest(table string, src *iceberg.TableMetadata) (map[string]any, error) {
	schema, err := src.SchemaByID(nil)
	if err != nil {
		return nil, err
	}
	var schemaDoc any
	if err := json.Unmarshal(schema, &schemaDoc); err != nil {
		return nil, fmt.Errorf("iceberg: schema: %w", err)
	}
	request := map[string]any{"name": table, "schema": schemaDoc}
	if v := replicaFormatVersion(src); v > 0 {
		// The one property that is not about the source's storage but about
		// what the replica has to be able to hold.
		request["properties"] = map[string]string{formatVersionProp: strconv.Itoa(v)}
	}
	if spec, ok := defaultOf(src.Raw["partition-specs"], src.Raw["default-spec-id"], "spec-id"); ok {
		request["partition-spec"] = spec
	}
	if order, ok := defaultOf(src.Raw["sort-orders"], src.Raw["default-sort-order-id"], "order-id"); ok {
		request["write-order"] = order
	}
	return request, nil
}

// deleteFilesFormatVersion is the format version a replica needs before a
// catalog that places its own tables will take delete files in it. Iceberg
// itself has allowed them since v2; Unity Catalog answers "Iceberg delete
// files are not supported with format version < 3", and a replica that
// cannot hold what the source has is not a replica.
const deleteFilesFormatVersion = 3

// formatVersionProp is how a create request asks for one.
const formatVersionProp = "format-version"

// replicaFormatVersion is the format version to ask the catalog for, or zero
// to leave the choice to it.
//
// Asked of the source's own history: a table whose snapshots have never
// carried a delete file needs nothing said, and takes whatever the catalog
// makes by default — which is what every replica made so far has done. One
// that has carries row-level deletes, and the replica has to be a version
// that admits them.
func replicaFormatVersion(src *iceberg.TableMetadata) int {
	if !hasDeleteFiles(src) {
		return 0
	}
	if src.FormatVersion > deleteFilesFormatVersion {
		return src.FormatVersion
	}
	return deleteFilesFormatVersion
}

// hasDeleteFiles reports whether any snapshot of the source says it carries
// row-level deletes. The snapshot summary is the cheap answer — no manifest
// is read to find out — and a summary that counts them is written by every
// engine that makes them.
func hasDeleteFiles(src *iceberg.TableMetadata) bool {
	for _, s := range src.Snapshots {
		if snapshotHasDeleteFiles(s) {
			return true
		}
	}
	return false
}

// snapshotHasDeleteFiles is that question asked of one snapshot.
func snapshotHasDeleteFiles(s iceberg.Snapshot) bool {
	for _, key := range []string{"total-delete-files", "added-delete-files",
		"added-equality-delete-files", "added-position-delete-files"} {
		if n, err := strconv.Atoi(strings.TrimSpace(s.Summary[key])); err == nil && n > 0 {
			return true
		}
	}
	return false
}

// defaultOf picks the entry of a metadata list whose id field is the one the
// table calls its default, and returns it as a document to send on. An entry
// with no fields is left out: it is the absence of a spec, and a catalog
// answers that for itself.
func defaultOf(list, id json.RawMessage, idKey string) (any, bool) {
	if len(list) == 0 || len(id) == 0 {
		return nil, false
	}
	var want int
	if json.Unmarshal(id, &want) != nil {
		return nil, false
	}
	var entries []map[string]any
	if json.Unmarshal(list, &entries) != nil {
		return nil, false
	}
	for _, e := range entries {
		got, ok := e[idKey].(float64)
		if !ok || int(got) != want {
			continue
		}
		fields, _ := e["fields"].([]any)
		if len(fields) == 0 {
			return nil, false
		}
		return e, true
	}
	return nil, false
}

// placementOf reads a load or create reply for where the table's files go.
func placementOf(t *iceberg.LoadedTable) (*Placement, error) {
	if t.Metadata == nil {
		return nil, fmt.Errorf("iceberg: the catalog answered with no metadata for the table")
	}
	location := strings.TrimSuffix(strings.TrimSpace(t.Metadata.Location), "/")
	if location == "" {
		return nil, fmt.Errorf("iceberg: the catalog gave the table no location")
	}
	p := &Placement{Meta: t.Metadata, MetadataDir: location + "/metadata", DataDir: location + "/data"}
	if v := strings.TrimSuffix(strings.TrimSpace(t.Metadata.Properties[metadataPathProp]), "/"); v != "" {
		p.MetadataDir = v
	}
	if v := strings.TrimSuffix(strings.TrimSpace(t.Metadata.Properties[dataPathProp]), "/"); v != "" {
		p.DataDir = v + "/data"
	}
	vended, err := vendedStore(location, t.Config)
	if err != nil {
		return nil, err
	}
	if vended != nil {
		p.Store, p.Bucket = vended.Store, vended.Bucket
	}
	return p, nil
}

// Vend builds a store for a table's storage out of the credentials the
// catalog handed over with it, or answers nothing when it handed over none.
func (r *restSide) Vend(ctx context.Context, namespace, table string) (*Vended, error) {
	loaded, err := r.cat.LoadTable(ctx, namespace, table)
	if err != nil {
		return nil, err
	}
	if loaded.Metadata == nil {
		return nil, nil
	}
	return vendedStore(loaded.Metadata.Location, loaded.Config)
}

// vendedStore is the store a catalog's own credentials open, for the
// location it gave them for.
//
// The Iceberg REST specification carries these in the load reply's config
// map, keyed by the scheme they belong to. Unity Catalog's managed container
// is reachable no other way: the principal that holds the catalog credential
// is refused at the storage account, and the SAS in the reply is scoped to
// the one table directory and lives about an hour — which is why it is read
// afresh for every table on every pass rather than kept.
func vendedStore(location string, config map[string]string) (*Vended, error) {
	if len(config) == 0 {
		return nil, nil
	}
	scheme, rest, ok := strings.Cut(location, "://")
	if !ok {
		return nil, fmt.Errorf("iceberg: the table's location %q has no scheme", location)
	}
	bucket, _, _ := strings.Cut(rest, "/")
	switch strings.ToLower(scheme) {
	case "abfss", "abfs":
		// abfss://<container>@<account>.dfs.core.windows.net/...
		container, host, ok := strings.Cut(bucket, "@")
		if !ok {
			return nil, fmt.Errorf("iceberg: the table's location %q is not <container>@<account>", location)
		}
		sas := config["adls.sas-token."+host]
		if sas == "" {
			return nil, nil
		}
		account, _, _ := strings.Cut(host, ".")
		store, err := cloud.NewAzureClient(cloud.AzureConfig{
			Account: account, Container: container, Auth: cloud.AzureAuthSAS, SASToken: sas})
		if err != nil {
			return nil, err
		}
		return &Vended{Store: store, Bucket: bucket, Scheme: scheme}, nil
	case "s3", "s3a":
		key, secret := config["s3.access-key-id"], config["s3.secret-access-key"]
		if key == "" || secret == "" {
			return nil, nil
		}
		region := config["s3.region"]
		if region == "" {
			region = config["client.region"]
		}
		store, err := cloud.NewS3Client(cloud.S3Config{Bucket: bucket, Region: region, Endpoint: config["s3.endpoint"],
			AccessKeyID: key, SecretAccessKey: secret, SessionToken: config["s3.session-token"]})
		if err != nil {
			return nil, err
		}
		return &Vended{Store: store, Bucket: bucket, Scheme: scheme}, nil
	}
	return nil, nil
}

// CommitPlaced moves a replica the catalog placed on by the snapshots it
// lacks.
//
// Two things are the catalog's own here and have to be translated rather than
// copied. Schema ids: the replica files each schema under an id it assigns,
// so a snapshot's schema is found in the replica by what the schema says
// (SchemaFingerprint), and a schema the replica has never seen is added
// first, in a commit of its own, because its id is not known until the
// catalog answers with it. Locations: every path in the snapshot is the
// source's, and rw is what makes it the replica's.
func (r *restSide) CommitPlaced(ctx context.Context, namespace, table string, src *iceberg.TableMetadata, pending []iceberg.Snapshot, rw iceberg.Rewrites, rows map[int64]RowRange) error {
	if len(pending) == 0 {
		return nil
	}
	wanted := map[int]bool{src.CurrentSchemaID: true}
	for _, s := range pending {
		if s.SchemaID != nil {
			wanted[*s.SchemaID] = true
		}
	}
	target, err := r.Load(ctx, namespace, table)
	if err != nil {
		return err
	}
	schemaIDs, missing, err := mapSchemas(src, target, wanted)
	if err != nil {
		return err
	}
	if len(missing) > 0 {
		var adds []map[string]any
		for _, raw := range missing {
			var doc any
			if err := json.Unmarshal(raw, &doc); err != nil {
				return fmt.Errorf("iceberg: schema: %w", err)
			}
			adds = append(adds, map[string]any{"action": "add-schema", "schema": doc})
		}
		if _, err := r.cat.CommitUpdates(ctx, namespace, table, nil, adds); err != nil {
			return fmt.Errorf("add the source's schemas: %w", err)
		}
		if target, err = r.Load(ctx, namespace, table); err != nil {
			return err
		}
		if schemaIDs, missing, err = mapSchemas(src, target, wanted); err != nil {
			return err
		}
		if len(missing) > 0 {
			return fmt.Errorf("the replica did not take %d of the source's schemas", len(missing))
		}
	}
	// The replica's own clock. A catalog that writes its own metadata may
	// refuse an update stamped before the last one it wrote — Unity Catalog
	// does — and a replica is always made after the snapshots it is catching
	// up with. So a snapshot that predates the replica is moved to just after
	// whatever the replica last recorded, in the order the source made them,
	// and the moment it actually happened is kept in the summary rather than
	// thrown away.
	clock := target.LatestTimestampMS()
	if now := time.Now().UnixMilli(); now > clock {
		clock = now
	}

	// One snapshot to a commit, and the branch moved with it. A catalog that
	// owns its metadata writes a metadata file per commit and may take only
	// one snapshot at a time (Unity Catalog answers 409 "Adding multiple
	// snapshots in a single update is not supported"), so the history is
	// replayed the way the source made it rather than folded into one update.
	for _, snap := range pending {
		stamp := snap.TimestampMS
		summary := snap.Summary
		if stamp <= clock {
			stamp = clock + 1
			summary = map[string]string{}
			for k, v := range snap.Summary {
				summary[k] = v
			}
			summary[sourceTimestampKey] = strconv.FormatInt(snap.TimestampMS, 10)
		}
		clock = stamp
		manifestList, err := rw.Apply(snap.ManifestList)
		if err != nil {
			return err
		}
		doc := map[string]any{
			"snapshot-id": snap.ID, "sequence-number": snap.SequenceNumber, "timestamp-ms": stamp,
			"manifest-list": manifestList, "summary": summary,
		}
		// A version 3 snapshot claims a range of row ids: where its rows begin
		// and how many it adds. The range is the one the copy handed out to
		// this snapshot's manifests, so what the snapshot claims and what its
		// manifests say are the same arithmetic.
		if rng, ok := rows[snap.ID]; ok {
			doc["first-row-id"] = rng.First
			doc["added-rows"] = rng.Added
		}
		if snap.ParentID != nil {
			doc["parent-snapshot-id"] = *snap.ParentID
		}
		if snap.SchemaID != nil {
			doc["schema-id"] = schemaIDs[*snap.SchemaID]
		}
		updates := []map[string]any{
			{"action": "add-snapshot", "snapshot": doc},
			{"action": "set-snapshot-ref", "ref-name": "main", "type": "branch", "snapshot-id": snap.ID},
		}
		committed, err := r.cat.CommitUpdates(ctx, namespace, table, nil, updates)
		if err != nil {
			return fmt.Errorf("snapshot %d: %w", snap.ID, err)
		}
		// The catalog stamps the metadata file it just wrote with its own
		// clock, which is ahead of the snapshot it was given, so the next
		// one is measured against what it says rather than against ours.
		if committed != nil && committed.LatestTimestampMS() > clock {
			clock = committed.LatestTimestampMS()
		}

	}
	// The schema the source is on now, which is not always the one the
	// replica was created with: a source that evolved after the replica was
	// made is caught up here.
	if target.CurrentSchemaID != schemaIDs[src.CurrentSchemaID] {
		_, err = r.cat.CommitUpdates(ctx, namespace, table, nil, []map[string]any{
			{"action": "set-current-schema", "schema-id": schemaIDs[src.CurrentSchemaID]}})
		if err != nil {
			return fmt.Errorf("set the replica's current schema: %w", err)
		}
	}
	return nil
}

// mapSchemas pairs the source's schema ids with the replica's by what each
// schema says, and returns the source schemas the replica does not have.
func mapSchemas(src, target *iceberg.TableMetadata, wanted map[int]bool) (map[int]int, []json.RawMessage, error) {
	ids := map[int]int{}
	var missing []json.RawMessage
	order := make([]int, 0, len(wanted))
	for id := range wanted {
		order = append(order, id)
	}
	sort.Ints(order)
	for _, id := range order {
		want := id
		raw, err := src.SchemaByID(&want)
		if err != nil {
			return nil, nil, err
		}
		fingerprint, err := iceberg.SchemaFingerprint(raw)
		if err != nil {
			return nil, nil, err
		}
		if got, ok := target.SchemaIDOf(fingerprint); ok {
			ids[id] = got
			continue
		}
		missing = append(missing, raw)
	}
	return ids, missing, nil
}

// sourceStringColumns is which field ids the source table holds strings
// under, over every schema it has ever had. A bound in a manifest names the
// column by the id the file was written with, which may belong to a schema
// the table has since moved on from.
func sourceStringColumns(src *iceberg.TableMetadata) (map[int]bool, error) {
	out := map[int]bool{}
	schemas := src.Schemas
	if len(schemas) == 0 {
		current, err := src.SchemaByID(nil)
		if err != nil {
			return nil, err
		}
		schemas = []json.RawMessage{current}
	}
	for _, raw := range schemas {
		fields, err := iceberg.SchemaFields(raw)
		if err != nil {
			return nil, err
		}
		for _, f := range fields {
			var typ string
			if json.Unmarshal(f.Type, &typ) == nil && typ == "string" {
				out[f.ID] = true
			}
		}
	}
	return out, nil
}
