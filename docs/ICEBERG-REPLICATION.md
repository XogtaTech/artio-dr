# Iceberg replication: one lake to another, asynchronously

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

Not yet: streaming copies — each object is read and written whole, so a
pod must ask for what its workers hold (platform demo finding 56); the
continuous mode past a first pass (the incremental commit —
add-snapshot, set-snapshot-ref — is written, not yet exercised by a day
landing after the replica exists); snapshot expiry following the primary;
ZooKeeper-held state and leadership; a REST or Glue *target* other than
BigLake; the reverse direction. Each is the same shape as what exists.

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
stateFile: /var/lib/artio/iceberg-state.json
pollIntervalMs: 60000
copyWorkers: 8
```

Store kinds are `s3`, `gcs`, `azure` and `local`. An Azure store names the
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
