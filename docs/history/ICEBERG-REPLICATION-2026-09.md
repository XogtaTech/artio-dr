# Iceberg replication: one lake to another, asynchronously

> **History.** This is the design note and build log for the Iceberg
> replicator, written as it was built in September 2026, with its
> measurements. Dated sections describe the code as it was on that date; a
> "not yet" here may since have been done. The current reference is
> [docs/ICEBERG-REPLICATION.md](../ICEBERG-REPLICATION.md) and the README.

The plan for keeping a second cloud's Iceberg lake current from a first,
the way Artio DR keeps a DR cluster current from a Hadoop primary: from
change events, not scans, with recovery point bounded by link throughput.

## The change stream is the table's own

An Iceberg table keeps its history in its metadata: the current metadata
pointer names the current snapshot, every snapshot names a manifest list,
every manifest names the data files it added or removed. A new snapshot
is a complete, typed statement of what changed — the same kind of event
NameNode inotify gives the daemon today, with no listing and no scan.
Polling a catalog for each table's current metadata location is one
small request per table per interval; a catalog that emits events
(EventBridge for Glue, Pub/Sub for BigLake) can wake the poller sooner
but is not required.

## Where it plugs in (the Go daemon)

Modelled on `internal/hmsstream`, not on `internal/replication`:

| hmsstream | iceberg |
|---|---|
| `Source.GetNextNotifications(ctx, lastEventID, max)` | `Source.CurrentMetadata(ctx, table) (location string, snapshotID int64)` — an Iceberg REST client (BigLake, Polaris, any REST), a Glue client |
| `Poller` on `PollInterval`, contiguity check | poll the pointer, walk the snapshot log from the last replicated snapshot to the current one, in order |
| `State.UpdateHMSWatermark` | a sibling znode per table, `<ns>/iceberg/<catalog>/<db>/<table>` = last replicated snapshot id and metadata location; `zkstate.Watermarks` stays the three-field contract it is |
| `Event`, `Normalize` | `Snapshot{table, id, parentID, sequence, addedDataFiles, removedDataFiles, manifestList, manifests, metadataFile}` |
| `Sink.Handle(ctx, Event)` | emits `[]replication.Operation` |

Emitting `replication.Operation` (`internal/replication/operations.go`:
`{TxID, Kind, SourcePath, DestPath, FileSize}`) with the snapshot's
sequence number as `TxID` means the delay buffer, the fan-out with
per-sink routes, the dependency DAG with `SUBTREE_SYNC` as a barrier,
the observer and every metric work unchanged. `OperationHandler.Execute`
exists for callers that build operations directly. Order inside a
snapshot: data files, then manifests, then the manifest list, then the
metadata file — the metadata-after-data gate the daemon already has
(`hmsstream.Poller.DataCurrent`) — and only then the catalog commit.

Filtering reuses `PathFilter` on a synthetic scope path
`/<catalog>/<db>/<table>`, as `hmsstream.Event.ScopePath()` does.

## The sink: two halves

**Files.** `ObjectSink` (`internal/replication/object_sink.go`) already
strips a source prefix and prepends a target one, streams source to
`Store.PutStream`, journals, honours WORM. What is missing is content
rewriting: Iceberg metadata files, manifest lists and manifests embed
absolute locations (`s3://bucket/...`), and a replica on GCS needs them
as `gs://...`. One optional hook on `ObjectSink`,

    Transform func(key string, body []byte) ([]byte, bool)

applied between `openSource` and `PutStream` only when the key is a
metadata object (`metadata/*.json`, `*.avro` under `metadata/`), keeps
the streaming path for data files. Manifests and manifest lists are Avro
with the paths as string fields: the rewrite is a decode, a string
replace of the location prefix, an encode — the one new dependency the
static binary takes, an Avro codec. `metadata.json` is JSON and rewrites
as text, the way `hmsstream.LocationRewrite.RewriteBody` rewrites HMS
message bodies today.

**The commit.** After the files land, the snapshot is registered in the
target catalog: for an Iceberg REST catalog (BigLake, Polaris) an
`updateTable` with `add-snapshot` and `set-current-snapshot`, or the
simpler register-table with the rewritten metadata location; for Glue an
`UpdateTable` of `metadata_location`. This is a metadata sink, and the
daemon's metadata seam is HMS-shaped and singular (`main.go`
`buildHMSPoller`, one `metadata.kind == HMS`). Rather than widen that:
a new operation kind, `COMMIT_SNAPSHOT`, appended to the snapshot's
operations after its files, which `ObjectSink` ignores and a small
`IcebergCatalogSink` handles — one catalog client per sink, the target
table created on first sight with the rewritten metadata. The DAG's
barrier semantics order it after the files.

## What it does and does not promise

- One writer per table. Iceberg commits are optimistic per catalog; two
  clouds writing the same table need a conflict rule nobody has a good
  one for. The primary writes, the replica follows, failover moves the
  writer — `WormRestoreTool --as-of-txid` becomes "as of snapshot".
- Snapshots arrive whole. A replica never shows a snapshot whose files
  are not all there; it may show an older snapshot than the primary for
  as long as the link takes.
- Retention follows the primary: a snapshot the primary expires is
  expired on the replica by the same walk of the metadata (removed
  files → `DELETE` operations, then the commit that drops the snapshot).
- Egress is paid once per byte per extra cloud.

## Against the demo

The demo's lake: `raw.*`, `silver.*`, `gold.*` on S3 under Glue, six days
deep; the same three namespaces on GCS under BigLake, one day deep from
the synchronous fan-out and the GKE run. The first target for the
replicator is the five days the synchronous shape never carried: point it
at Glue, let it walk each table's snapshot log from the beginning, land
the files on the GCS bucket under `replica/`, commit into BigLake as
`raw_replica.*` / `silver_replica.*` / `gold_replica.*`, and then run the
GKE pipelines against the replica namespaces: the same day-6 gold, from
replicated bronze. That is DR across clouds and platform-agnostic
compute in one pass.

## Order of work

1. `internal/icebergstream`: the REST and Glue catalog clients (hand-rolled
   HTTP, in the daemon's style), the metadata reader (`metadata.json`,
   manifest list, manifests), the snapshot walk, the poller, the per-table
   znode.
2. `ObjectSink.Transform` and the Iceberg rewriter (JSON text, Avro
   manifests).
3. `OperationCommitSnapshot` and `IcebergCatalogSink` (REST first, Glue
   second).
4. Config: `iceberg:` under `artio.dr` — the source catalog, the tables or
   namespaces, the poll interval; per sink, `metadata.kind: ICEBERG` with
   the target catalog and the namespace mapping.
5. Tests in the repo's style: an in-process fake REST catalog and fake
   object store over `httptest`; a real run against the demo's Glue and
   BigLake, recorded in the platform demo's guide.

## What exists (2026-09-05)

`artio-drd iceberg <config.yaml> [--once]` — `internal/iceberg` (metadata
and manifest readers, ordered location rewrites, an Iceberg REST client, a
Glue reader), `internal/icebergrepl` (the walk, the copies, the register
or commit, a JSON state file), `internal/cloud` gains a Google token
source for any scope and a SigV4 signer for any service; the Avro codec
is vendored (`hamba/avro`, pure Go, the static binary stays static).

Proven against the platform demo: the whole lake — eight tables, 34 GB,
every snapshot (twelve on each bronze table, eleven on the dimension, six
on each gold) — replicated from Glue over S3 to BigLake over GCS in one
pass of 35 minutes through a laptop's link and then, as a Job on the GKE
cluster beside the target with Workload Identity for its own cloud and the
source's keys from a secret (`artio-drd/Dockerfile`), in 10 minutes 35
seconds — the profile snapshots at about 100 MB/s; and every probe of the
replicas (bronze partitions, dimension versions, gold days, the stream's
windows) reads the same as Glue's, to the cent.
One rule BigLake taught: a registered table's metadata must live under
the catalog's warehouse by namespace and table, so a table's location is
rewritten to where the target wants it and only the landed data files
follow the replica prefix (platform demo finding 54).

One thing the same run found in the object stores, which is not about
Unity at all: every client took `http.Client{Timeout: 5 * time.Minute}`,
and that deadline covers the whole exchange, the streaming of the body
included. It is therefore not a timeout on a stalled transfer but a
ceiling on object size — at a link's rate, any object that takes longer
than five minutes to move is refused however healthily it is moving, and
moving exactly those objects is what the daemon is for. A 1.1 GB
dimension over a laptop's uplink is what found it. The clients now bound
being *stuck* instead (`internal/cloud/http.go`): how long a connection
may take to establish, how long the server may take to answer with a
header, and — for a streamed body — how long it may go without
delivering a byte, a timer every byte resets. Past that, the operation's
own context is what ends it.

Not yet: streaming copies — each object is read and written whole, so a
pod must ask for what its workers hold (platform demo finding 56); the
continuous mode past a first pass (the incremental commit —
add-snapshot, set-snapshot-ref — is written, not yet exercised by a day
landing after the replica exists); snapshot expiry following the primary;
ZooKeeper-held state and leadership. Each is the same shape as what
exists.

## A catalog that owns its tables (2026-09-07)

Every target above works the same way: the replicator picks the
directory, writes a metadata file beside the data, and hands the catalog
that file to register. Databricks Unity Catalog does not work that way,
and a managed Iceberg table there is the first target that had to be
asked rather than told. Five things follow, and none of them is decided
by the catalog's name — each is asked of the catalog or of the table, so
a second catalog of the same shape needs no second case and every target
that registers goes on registering.

**Created, not registered.** A REST server lists the calls it serves in
its config response. Unity lists everything but
`POST /v1/{prefix}/namespaces/{namespace}/register`: a managed table is
the catalog's own, it assigns the storage and it writes the metadata, so
foreign metadata could only ever be attached read-only. A server that
lists the endpoints and not that one gets the replica created from the
source table's current schema, partition spec and sort order
(`internal/icebergrepl/placed.go`); a server that lists nothing is
registered to, as before.

**No properties travel.** The source's properties describe a lake the
replica is not in. `schema.name-mapping.default` in particular is one
Unity refuses outright — on creation and on commit alike — and one the
replica does not need, because its files are given field ids instead.

**Two directories, not one.** The table says where its files go and the
answers differ: Unity reports `location` as the metadata subtree, ending
`/_iceberg`, and `write.data.path` as the table directory. A commit
naming data under the metadata subtree is refused. So the replica gets
two rewrite rules — the source's `metadata/` subtree to the table's
metadata directory, and everything else the table names, including the
landed files outside its own directory, beneath the table's data
directory, keeping its key so the same file lands in the same place on
every pass.

**And the way in is the catalog's.** Unity's managed container is closed
to the principal that holds the catalog credential; the load reply
carries a SAS scoped to that one table's directory, good for about an
hour. `store: {kind: catalog}` says the deployment has no store of its
own for that side and the table's own reply is the way in. Either side
may say it: a table read *out* of Unity is reached the same way.

**Field ids in the data files.** A reader names a data file's columns by
the Iceberg field ids in its Parquet schema or, for a file that has
none, through the table's name mapping. Files written against a Glue
table carry no ids, and a replica with no name mapping has no other way
to name them: the commit is still accepted and then every query fails
with "Spark read schema expects field Ids, but Parquet file schema
doesn't contain any field Ids". So a replica with no name mapping has
each Parquet file stamped as it streams (`internal/iceberg/parquet.go`):
the file is copied byte for byte and a corrected footer — the Thrift
`FileMetaData`, with `field_id` on every column — is appended after the
one it arrived with, which is the footer a reader finds when it seeks
back from the end. Every page, row-group offset and statistic stays
exactly as the source wrote it, which is what keeps the copied manifest
true; the length changes, so the manifest's `file_size_in_bytes` is
corrected to match. Flat schemas only: a nested column's leaves have no
name in the file that says which id is which, and a wrong id names a
different column silently, so the case is refused rather than guessed.

The commit itself is replayed rather than folded: a catalog that writes
its own metadata writes a file per commit, may take only one snapshot at
a time (Unity answers 409 to two), and refuses an update stamped before
the last one it wrote — and a replica is always made after the snapshots
it is catching up with. So the snapshots go one to a commit with the
branch moved each time, a snapshot that predates the replica is stamped
just after whatever the replica last recorded, and the moment it actually
happened is kept in the summary as `artio-dr.source-timestamp-ms`. The
schema each names is found in the replica by what the schema says rather
than by the number the source filed it under, because the ids are the
catalog's to assign.

Two repairs came with it, because a catalog that reads what it is given
refuses what the others tolerated. A string bound truncated to sixteen
*bytes* rather than sixteen code points is not valid UTF-8, and
Databricks refuses the whole commit with `[ErrorCode: 2012]`, naming
nothing; the copy cuts a lower bound back to its last whole character
and raises an upper bound so it still bounds what it bounded.

And the manifest's own schema. A manifest is not an Avro file whose
schema its writer chose: the Iceberg specification fixes it field by
field, and much of what it fixes lives in the properties Avro's
*canonical* form is defined to drop — `field-id` on every field,
`element-id` on every list, and `logicalType: "map"` on the arrays of
key/value records that carry `column_sizes`, `value_counts`,
`null_value_counts`, `nan_value_counts` and the two bounds. A writer that
renders the schema in canonical form leaves a manifest every Go reader
tolerates and Iceberg on the JVM refuses: "Not a list type: map<int,
long>", and the commit that names it is refused whole. The demo's own
lake holds both kinds *in the same table* — the manifests written before
a change of writer carry everything, the later ones carry none of it —
which is why a replica can commit its first seven snapshots and stop on
the eighth, and why a table whose manifests all predate the change
replicates without complaint.

So the schema is written from the specification rather than from whatever
arrived (`internal/iceberg/manifest.go`): every annotation the
specification fixes is put back where the source left it out, and one the
source did state is never overwritten. The ids are not remembered from
the specification but checked against it — a test walks a manifest and a
manifest list that a writer wrote in full and asserts that what would be
restored is exactly what those files already carry, no more and none
different. The one place the specification does not fix an id is a data
file's partition values, whose ids are the table's own; those come from
the partition spec the manifest carries in its own metadata. Repaired,
a manifest that arrived with one field id and no logical types leaves
carrying the same thirty-four ids, six logical types and two element ids
as the well-formed manifest beside it.

## Delete files, and what version 3 asks in return (2026-09-07)

A table whose snapshots carry row-level deletes cannot be replicated into
Unity at the version the source is: "Iceberg delete files are not
supported with format version < 3". Unity *will* create a managed table at
version 3 — `properties: {"format-version": "3"}` on the create request,
and the table it answers with says 3 — and it will take a version 2
history into it, but version 3 asks for something version 2 never had.

**Row lineage.** A version 3 table gives every row an id, and refuses a
snapshot without one: first "Cannot add a snapshot: first-row-id is
null", then "Invalid added-rows (required when first-row-id is set)",
then "Iceberg tables in V3 and above must have firstRowId in data files".
That last one is not about delete files at all — a table with none,
created at version 3, is refused in exactly the same words, which is what
isolates it as a property of the version rather than of the deletes. The
specification's own answer is inheritance: a data file whose
`first_row_id` is null takes it from the manifest that added it. So the
copy supplies one field per manifest in the manifest list, not one per
data file, and the replica does the counting — each manifest a snapshot
adds takes a range as wide as the rows it adds, a manifest carried over
keeps the range it was given, and what the snapshot claims and what its
manifests say are the same arithmetic.

**A referenced data file.** Unity reads `referenced_data_file` on every
delete entry of a version 3 table and refuses the commit when it is not
there ("Can not create a Path from a null string"). For a position delete
that field is honest — it is the file the positions are in. For an
*equality* delete, which matches by value and belongs to no single file,
there is no such file, and what the copy writes there is one of the
snapshot's own data files. This is the one place a replica states
something it cannot know, and it is worth knowing how far it is trusted:
pointed deliberately at a data file the deletes do not target, Databricks
still applied every delete and the row count was still exactly the
source's. It requires the field; it does not prune by it. If that ever
changes, a replica would silently lose deletes, and this is the line to
revisit.

Proven against the platform demo, 2026-09-07: `silver.customer_dim` — the
SCD2 dimension, 23 snapshots, 1.31 GB, eleven equality delete files —
replicated from Glue over S3 into a Unity managed table at version 3 in
5m37s, and read back through Databricks SQL at 11,026,199 rows, which is
exactly what the source's own manifests say it holds (12,052,398 rows of
data less 1,026,199 rows of deletes).

Proven against the platform demo, 2026-09-07: `snook_demo.branch` on
Glue over S3 — four snapshots, two schemas, a partition spec, files
landed outside the table directory — replicated into
`snook_demo_dbx.probe.branch`, a Unity managed table, and read back
through the catalog, through `artio-etl` over Unity's Iceberg REST
endpoint (60 rows), and through Databricks SQL, at the head and at an
earlier version. And the reverse: `snook_demo_dbx.precheck.branch`, a
Unity managed table, replicated out to BigLake over GCS and loaded there
— the register path, unchanged, from a source whose catalog owns its
storage and vends the way into it. That direction taught two more:
a metadata file may arrive compressed (every one Unity writes is, and is
named `.gz.metadata.json`), so it is read through gzip and the copy is
compressed again under the name it keeps; and the source's
`write.data.path` and `write.metadata.path` say where the *source's*
files are kept, so they are left out of the copy — the replica's files
are where this run put them, and BigLake refuses the property outright.

## Configuration

`artio-drd iceberg <config.yaml>` reads one replication: a source and a
target, each a catalog and the object store its tables live on
(`internal/icebergrepl/replicator.go` `Config`). Secrets are better
mounted than written: every key that names one (`secretAccessKey`,
`accountKey`, `sasToken`, `clientSecret`, `accessToken`) may also come
from the pod's identity or a key file the config names by path.

```yaml
source:
  catalog: {kind: glue, region: eu-west-1}
  store:   {kind: s3, bucket: lake-primary, region: eu-west-1}
  namespaces: [raw, silver, gold]
target:
  catalog:
    kind: biglake
    project: finance
    warehouse: bl://projects/finance/catalogs/lake
    location: gs://lake-replica/warehouse
    tableLayout: "{ns}/{table}"
  store: {kind: gcs, bucket: lake-replica, prefix: replica}
  namespaceSuffix: _replica
  # namespaceMap renames a namespace outright, for the ones whose name on
  # the other side is not the source's with a suffix:
  # namespaceMap: {artio_demo: probe}
stateFile: /var/lib/artio/iceberg-state.json
pollIntervalMs: 60000
copyWorkers: 8
```

Store kinds are `s3`, `gcs`, `azure`, `local` and `catalog`. `catalog` is
the absence of a store of one's own: the catalog owns its tables'
storage and hands out the credentials for it with each table, which is
how a Unity Catalog managed table is reached in either direction. An Azure store names the
storage account and the container (the ADLS filesystem); its locations are
`abfss://<container>@<account>.dfs.core.windows.net/...`, and `bucket` is
derived as that host, so it need not be spelled out — set it only for a
sovereign cloud or an emulator whose host differs. Auth is one of
`accountKey`, `sasToken`, or `tenantId` + `clientId` + `clientSecret`:

```yaml
store:
  kind: azure
  account: lakeacct
  container: lake
  tenantId: 00000000-0000-0000-0000-000000000000
  clientId: 11111111-1111-1111-1111-111111111111
  clientSecret: ${AZURE_CLIENT_SECRET}   # or accountKey / sasToken
  prefix: replica
```

A Databricks Unity Catalog target names the workspace host and the
catalog as its warehouse, and takes no store of its own:

```yaml
target:
  catalog:
    kind: databricks
    uri: adb-0000000000000000.0.azuredatabricks.net
    warehouse: my_catalog
    clientId: ${AZURE_CLIENT_ID}
    clientSecret: ${AZURE_CLIENT_SECRET}
    tokenUrl: https://login.microsoftonline.com/${TENANT}/oauth2/v2.0/token
    scope: 2ff814a6-3304-4ab8-85cb-cd0e6f879c1d/.default
  store: {kind: catalog}
```

`location` and `tableLayout` are not read for such a target: the catalog
places its own tables and says where their files go.

Catalog kinds are `glue`, `rest`, `biglake`, `databricks` and `snowflake`.
A self-hosted REST catalog — Polaris, or any server of the specification —
authenticates with the client-credentials grant against its own token URL,
which cannot be derived from the host and so must be named; `clientId` and
`clientSecret` go together, and a config with one and not the other is
refused with the missing one named. `accessToken` is the alternative when
tokens are minted out of band and the replicator should hold no secret.

```yaml
catalog:
  kind: rest
  uri: https://polaris.example/api/catalog
  warehouse: lake
  tokenUrl: https://polaris.example/api/catalog/v1/oauth/tokens
  clientId: ${POLARIS_CLIENT_ID}
  clientSecret: ${POLARIS_CLIENT_SECRET}
  scope: PRINCIPAL_ROLE:ALL
  location: abfss://lake@lakeacct.dfs.core.windows.net/warehouse   # target only
  tableLayout: "{ns}/{table}"
```
