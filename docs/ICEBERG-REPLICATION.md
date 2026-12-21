# Iceberg replication

`artio-drd iceberg <config.yaml> [--once]` keeps a second Iceberg lake current
from a first. It reads each table's snapshot log through the source catalog,
streams every new snapshot's data and delete files to the target store, rewrites
manifests and metadata for the target's locations, and registers or commits the
snapshot in the target catalog. The README's "Two engines, one product" section
lists the catalog and store kinds on each side.

## What has run live

Against a demonstration lake, in September 2026 (measurements and the build
log in [history/ICEBERG-REPLICATION-2026-09.md](history/ICEBERG-REPLICATION-2026-09.md)):

- AWS Glue over S3 to GCP BigLake over GCS: eight tables, 34 GB, every
  snapshot, in one pass — 35 minutes over a laptop's uplink, 10 minutes 35
  seconds as a Job on a GKE cluster beside the target. Every probe of the
  replicas read the same as the source.
- Glue over S3 into a Databricks Unity Catalog managed table at format
  version 3 (23 snapshots, 1.31 GB, eleven equality delete files), read back
  through Databricks SQL at exactly the source's row count; and a Unity managed
  table out to BigLake over GCS.
- Continuously, for the platform demo's three business days: one daemon on the
  cloud that owned the workload polled its catalog and applied each new
  snapshot to the other two, with nothing scheduling or triggering it. On day
  3 the customer dimension, 1.16 GB rebuilt on AKS through Unity Catalog,
  reached Glue 3 seconds and BigLake 11 seconds after it was built.
- Apache Polaris on AKS over ADLS Gen2, both ways: Glue over S3 to Polaris
  (three gold tables of twelve snapshots each and the dimension's nineteen,
  1.29 GB in 1 minute 34 seconds, from a Job on AKS), and the next day's delta
  from Polaris back to Glue in 8 seconds and on to BigLake in 19 seconds. Glue
  and Polaris read back the same day of gold to the cent.
- The direction reversing with the workload: on days 7 to 9 the primary moved
  between AWS and GCP and the day's delta went forward (41 MB in 27 seconds)
  and back (41 MB in 14 seconds).

The demo's record is artio-ingest's `deploy/platform-demo/GUIDE.md`
(section 11) and `GUIDE-previous.md` (sections 5i to 5k).

Not run live: Snowflake, and the self-hosted REST catalogs Gravitino and
Nessie, as either side; these are tested against in-process fakes and the
object-store emulators.

## What it does and does not promise

- One writer per table. Iceberg commits are optimistic per catalog; two
  clouds writing the same table need a conflict rule nobody has a good
  one for. The primary writes, the replica follows, failover moves the
  writer — `WormRestoreTool --as-of-txid` becomes "as of snapshot".
- Snapshots arrive whole. A replica never shows a snapshot whose files
  are not all there; it may show an older snapshot than the primary for
  as long as the link takes.
- Retention does **not** yet follow the primary: a snapshot the primary
  expires stays on the replica, and its files stay in the target store,
  until it is expired there. Plan for the replica's storage to grow.
- Egress is paid once per byte per extra cloud.
- Locations are rewritten by the same rule as metastore locations (README,
  "Paths from the primary"). A rewrite owns a location only when its scheme
  and authority are exactly the rule's and the match ends at a segment
  boundary, so `s3://lake/raw/ledger-evil/…` is not `raw/ledger`'s and lands
  at its own key. The path after an owned prefix is a list of segments,
  checked and never cleaned, in the metadata file (decoded first, so a JSON
  escape is judged by what it means), in manifest lists and in manifests. A
  table that names an unsafe one anywhere is skipped as `unsafe-location`:
  nothing of it is committed, the refusal is logged and recorded under
  `refused` in the state file, and that metadata is not tried again; the
  table replicates as usual once its metadata pointer moves.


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

### Secrets in the config

A `${NAME}` in the config is expanded before it is parsed. Every `NAME`
honours `NAME_FILE`: the file's contents, trimmed, from an owner-only file
(mode `0400` or `0600`). A `NAME` that holds a credential — one whose name
contains `PASSWORD`, `SECRET`, `TOKEN`, `CREDENTIAL` or ends in `_KEY`, such as
`AWS_SECRET_ACCESS_KEY`, `AZURE_CLIENT_SECRET` or `POLARIS_CLIENT_SECRET` — is
read *only* from `NAME_FILE`: given as a plain variable it stops the replicator
at startup with a message naming `NAME_FILE`. Identifiers and locations
(`AWS_ACCESS_KEY_ID`, `AZURE_CLIENT_ID`, `*_URL`, `*_URI`, buckets, regions)
expand from the environment as before.

`-allow-env-secrets` (or `ARTIO_ALLOW_ENV_SECRETS=1`) accepts the plain
variable, with one warning per variable:

```sh
AWS_SECRET_ACCESS_KEY_FILE=/run/secrets/aws-secret-key artio-drd iceberg estate.yaml
artio-drd iceberg estate.yaml -allow-env-secrets   # plain variables, warned about
```
