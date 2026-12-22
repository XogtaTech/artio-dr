# Artio DR

**Continuous, event-driven disaster recovery for Hadoop and Iceberg lakes — source-available.**

Artio DR mirrors a primary Hadoop cluster to a DR cluster or to cloud object
storage, driven by change events rather than scheduled scans. It is a
source-available alternative to Cloudera BDR, Cirata LiveData Migrator, and
hand-scheduled `distcp`.

- **License:** Business Source License 1.1; production free under 50 employees and US$50M revenue, commercial licence otherwise, Apache-2.0 four years after each version's release (see [License](#license))
- **Status:** the Iceberg replicator has run live, continuously and in both directions, across AWS, Google Cloud and Azure (Glue, BigLake, Unity Catalog, Polaris); the Hadoop paths are early access — see [Status](#status).
- **Not covered:** Hive ACID (managed transactional) tables (detected and
  skipped), Ranger policies and encryption-zone creation — see [What it does not do](#what-it-does-not-do).
- **Pilots, commercial licences and questions:** contact@xogtatech.com
- **Home:** [xogtatech.com](https://xogtatech.com)

---

## Status

The current release is v1.6.0 ([CHANGELOG.md](CHANGELOG.md)).

**Early access.** Not yet a population of production deployments. Run it
alongside your existing DR path before you rely on it as the only one.

What has run live, outside this repository's test suite:

- **The Iceberg replicator**, against a demonstration lake in September 2026:
  AWS Glue over S3 to GCP BigLake over GCS (eight tables, 34 GB, every
  snapshot), Glue over S3 into and out of Databricks Unity Catalog, and Glue
  to and from Apache Polaris on AKS over ADLS Gen2. It ran continuously
  through the platform demo's business days, keeping the replicas in the
  other two clouds seconds behind whichever cloud built the day's tables, and
  reversed direction when the workload moved. Details and measurements in
  [docs/ICEBERG-REPLICATION.md](docs/ICEBERG-REPLICATION.md).

What has run only against containerized fixtures and emulators:

- **The HDFS and Hive Metastore paths**, Go and Java: a two-cluster HDFS
  harness, and a kerberized MiniKDC/MiniDFS/MiniKMS/HMS environment holding two
  encryption zones under different keys, so the key-disjoint copy is
  exercised end to end. Not yet against a production Hadoop cluster.
- **The HDFS path's object-store sinks** (S3, GCS, ADLS Gen2): against
  versitygw, fake-gcs-server and Azurite in CI, not against real cloud
  accounts. ADLS atomic rename has been exercised only against a local double.

What has not run at all against a real system: the Java engine's Hive
Metastore replayer (`ThriftHmsReplayer`) and AWS Glue replayer, which make
real calls but have never been pointed at a live metastore or Glue catalog;
the JournalNode (QJM) edit-log reader is a stub.

## What it does not do

Read this before comparing Artio DR with a supported commercial product.

- **Hive ACID (managed transactional) tables are not supported; both tiers
  detect and skip them.** A file-level copy cannot carry Hive's transaction
  state (open transactions, write IDs, compaction), so the DR copy of such a
  table could be inconsistent. The metastore bootstrap, the continuous
  metadata stream and the continuous file stream of both tiers skip any table
  whose parameters say `transactional=true` (full ACID or `insert_only`): its
  DDL is not replayed, and files under its location or inside a
  `base_`/`delta_`/`delete_delta_` directory are not copied. A table that
  becomes transactional through `ALTER TABLE` is excluded from that event on;
  its DR copy keeps the last non-transactional definition and data. Each
  table is logged once at WARN, counted in `artio_dr_acid_tables_excluded`
  and `artio_dr_acid_skipped_total{stream}`, and recorded: in the state
  store's ACID list on the Java tier, in `/health` (`acidExcludedTables`) on
  the Go tier, which keeps it in memory. To replicate such a table, convert
  it to an external table (`external.table.purge`) or to Iceberg, which is
  supported through the HMS catalog. On a stock Hive 3 estate managed tables
  are transactional by default.
- **Others do replicate ACID tables, to a cluster.** Cloudera Replication
  Manager (CDP Base 7.1.8+, dedicated policy type) and Cirata Data Migrator
  (Hive 3 to Hive 3) mirror managed transactional tables to an on-premises
  cluster; if that is your shape, they are the answer today. Cloudera states
  its ACID policies "cannot replicate data between cloud-based clusters", and
  nobody, ourselves included, mirrors them onto S3, ADLS or GCS.
- **The Go daemon replays only database, table and partition create, alter
  and drop** (including `ALTER_DATABASE`). Any other metastore event inside
  the replication scope (functions, constraints, column statistics, catalogs,
  schema registry, vendor events) is skipped, not replayed: the stream keeps
  going and the watermark moves past it, a warning names the event type (at
  most once per type every ten minutes), and
  `artio_dr_metadata_events_unsupported_total{event_type}` counts it. The DR
  metastore does not have those changes; use the Java tier where they matter.
  For a declared dataset each skip is also recorded, with its last
  occurrence, and keeps the dataset "not ready" until it is resolved or
  waived ([Recovery readiness](#recovery-readiness)).
- **Authorization state is not replicated:** no Ranger or Sentry policies,
  HMS roles or grants. Policies live in Ranger's own database, not in HDFS or
  the metastore, and often differ per site on purpose; carry them with
  Ranger's own export and import. A dataset can require the operator's
  attestation that this was done before it counts as ready
  ([Recovery readiness](#recovery-readiness)).
- **Encryption zones are not created on the target.** A zone is bound to a
  KMS key, and the DR site's keys are its own, so operators create the DR
  zones first. A missing DR zone no longer produces a plaintext copy: by
  default both tiers refuse to copy a file that is in an encryption zone on
  the primary when its DR path is in none (or, with `expectedEzKey`, in a
  zone with another key). The refusal fails that file, with an error naming
  it and `artio_dr_copy_refused_plaintext_total` counting it, and the daemon
  keeps running; the batch retries until the zone exists. A DR site meant to
  hold plaintext sets `allowPlaintextCopy: true` on the sink
  ([Encryption with a different key on each site](#encryption-with-a-different-key-on-each-site)).
- **Bulk copy belongs on the Java (Spark) tier.** The Go daemon streams bytes
  through one process, so its throughput is bounded by one node's link; it is
  sized for steady-state trickle (`copyWorkers`, default 8), not for a
  backfill.
- **Java engine: parts not finished or not yet proven.** The JournalNode
  (QJM) edit-log reader is a stub that no configuration selects; the Java
  metastore replayer (`ThriftHmsReplayer`) and AWS Glue replayer have never
  run against a live metastore or Glue catalog. The Go daemon's metastore
  replay is wired, but has run only against containerized metastores
  ([Status](#status)).
- **HDFS-to-HDFS copies are checked by length unless you ask for more.**
  `verify: sha256` adds a content check at the cost of a second read
  ([Copy verification](#copy-verification)).
- **The Go tier has no audit trail and fills 19 of the dashboard's 24
  series.** The audit writer (one RDBMS row per batch, `audit:` block) and the
  catch-up strategy counter are the Java tier's; the Go daemon ignores the
  `audit:` block, and the missing series are absent rather than zero.
- **Ownership preservation needs a DR-side superuser.** `setOwner` is
  superuser-only and degrades to a debug log when denied; permissions and
  times replicate with any writable principal.
- **It requires NameNode inotify and the HMS notification log.** If either is
  unavailable, or the log's retention is shorter than your worst outage, this
  design does not apply.
- **No commercial support.** No SLA, no vendor to escalate to.

## The problem

Keeping a DR cluster current means answering one question continuously: *what
changed?* The usual answers are expensive. `distcp` re-lists the tree, or
diffs two snapshots, and copies the difference on whatever schedule you set.
Recovery point is then bounded by how often you can afford to run it, and a
directory listing over a large namespace is not cheap.

Artio DR reads the change events the cluster already produces:

1. **HDFS NameNode inotify** — every file mutation, as a typed event
2. **Hive Metastore notification log** — every metadata mutation

No tree walk, no snapshot diff. Events are correlated and applied to the
target, and recovery point is bounded by link throughput rather than by a scan
interval.

Both tiers hold each change for a configurable window before applying it —
`delay.windowMs` on the Java engine, `delayWindowMs` on the Go daemon — so lag
is bounded *below* by that window and a reading beneath it means the
measurement is wrong rather than that replication is fast. Leaving it unset on
the Go daemon applies changes as fast as they are polled.

The window is not only about ordering. Work superseded inside it never crosses
the link, which matters most for the staging files ordinary writes produce:
`hdfs dfs -put` and DistCp write to a `._COPYING_` name and rename on
completion, so without a window the staging file crosses in full and the
renamed file crosses again. Measured on a 64 MB put: 128 MB and two copy tasks
without a window, 64 MB and one with.

### Why scheduling a copy does not get you there

`distcp` is a batch job, and the batch model has a floor no schedule can go
under.

- **A run cannot overlap itself.** The interval must exceed the run duration,
  so the recovery point is bounded below by how long one full pass takes. As
  the namespace grows, passes lengthen until they collide with the next
  scheduled start — at which point the schedule begins failing rather than
  tightening. Tuning the cron does not help; the floor is the pass.
- **Listing cost tracks the namespace, not the change.** A pass pays for every
  path whether or not it changed. Finding ten modified files among ten million
  costs the same as finding ten million.
- **`-diff` avoids the walk, at a price.** Snapshot diff needs snapshottable
  directories and an intact snapshot chain on both sides. Break the chain —
  a missed run, a pruned snapshot — and the next pass is a full copy.
- **Renames are expensive without it.** Outside snapshot diff a renamed
  directory reads as a delete plus a create, and the whole subtree copies
  again.
- **It carries no metadata.** Hive tables and partitions are a separate
  problem, with a separate tool and a separate schedule to keep aligned.

Cloudera inherits this for HDFS: Replication Manager drives `distcp` under a
policy scheduler. The policy layer adds sequencing constraints of its own —
see the Hive ACID policy ordering under *What it does well* below — but it cannot lower the floor, because the
floor is the copy, not the scheduler. Reading events instead of re-deriving
them is the only way under it, and that is the whole bet of this project.

## Two engines, one product

This is the part that differs most from the alternatives, which each have a
single execution model.

**`artio-drd` — the primary engine.** A static Go binary that owns the
continuous path: tail inotify and the HMS notification log, filter, correlate,
copy, checkpoint. It runs for years without a restart, holds leadership through
ZooKeeper, and has no JVM, no Spark, and no YARN in the loop. Failure in this
tier costs a checkpoint resume. Its credentials come from config, from
secret files, or from a pod's identity with no keys at all: GKE Workload
Identity (the metadata server) for GCS on both paths, and EKS Pod Identity or
ECS container credentials for S3 on the Iceberg path only — the HDFS path's S3
sink takes keys from config or the `AWS_*` variables (secret parts as
`*_FILE`; see [Secrets](#secrets)). IRSA (a web-identity token
exchanged with STS) is not implemented. So the same config runs from a laptop
and from a cluster.

**The Iceberg replicator (`artio-drd iceberg`).** A second Go path for
table-format lakes: it reads each table's snapshot log, copies every new
snapshot's data files streamed end to end (a chunk in memory per worker, never
a whole object), rewrites the manifests and metadata for the other lake's
locations, and commits the snapshot to the other catalog — either direction,
any catalog-and-store pair on each side. A table's own location maps under the
target catalog's warehouse; the rest of the bucket lands under a replica
prefix. It is asynchronous by design — a replica that trails the primary by
one poll interval — and it is the DR path for Iceberg estates, which the
edit-log engines below do not cover.

It is any-to-any across the sides it serves, because both sides come from
one interface pair:

| | catalogs (`catalog.kind`) | stores (`store.kind`) |
|---|---|---|
| AWS | `glue` | `s3` |
| GCP | `biglake` (or `rest` against BigLake's endpoint) | `gcs` |
| Azure | `rest` (Polaris on ADLS) | `azure` (ADLS Gen2: shared key, SAS, or service principal) |
| Databricks | `databricks` — Unity Catalog's Iceberg REST endpoint, OAuth client credentials or a pre-minted token | `azure` or `s3` (wherever the UC table's storage lives) |
| Snowflake | `snowflake` — the account's Iceberg REST endpoint, OAuth client credentials | `s3`, `gcs` or `azure` (the external volume) |
| On-premises | `rest` (a self-hosted REST catalog — Gravitino, Nessie, Polaris; `auth: none` for one that takes no credentials) | `local` (a mounted lake directory) or `s3`-compatible (MinIO) |

Any catalog pairs with any store on its side — Databricks UC over S3, UC over
ADLS, Snowflake over any external volume, a self-hosted catalog on a mounted
filesystem — so the directions AWS↔GCP proved extend to cloud↔cloud,
cloud↔on-prem, and on-prem↔on-prem without a new engine per pair. Databricks
and Snowflake read as sources and commit as targets through the same REST
protocol work BigLake uses; their kinds resolve the vendor's endpoint and
token URL from the host and default the OAuth scope. Note the replication
boundary honestly: UC and Snowflake commits are made through their Iceberg
REST endpoints, which is the format-level contract both publish — the
replicator does not drive Databricks' Delta-only paths or Snowflake's internal
storage, and a table whose files live in storage the configured store cannot
reach is refused at the first read, not silently skipped.

**Java + Spark — the fallback and bulk engine.** Owns the bounded work the
continuous path cannot do: initial FSImage seeding, edit-log replay after an
outage, and `distcp` rescue when the NameNode's retained log no longer reaches
back far enough. It also remains the continuous fallback while `artio-drd run`
is completed. Here the daemon dispatches to Spark executors on the DataNodes
and never touches data bytes itself.

The split is by workload, not by redundancy. Steady state should be cheap and
boring; catch-up should be able to saturate the cluster. One engine cannot be
good at both.

## Where it fits

| | `distcp` | Cloudera BDR | Cirata LiveData Migrator | Artio DR |
|---|---|---|---|---|
| Model | Batch, scheduled by you | Scheduled replication policies | Continuous | Continuous, event-driven |
| Change detection | Full listing, or snapshot diff | Snapshot diff for HDFS; metastore events for Hive ACID | Live interception | inotify + HMS notification log |
| Hive metadata | None — data only | Yes | Yes | Yes (HMS, Glue, or manifest) |
| Hive ACID tables | N/A — data only | Yes, dedicated policy (CDP Base 7.1.8+) — but not between cloud-based clusters | Yes, Hive 3 → Hive 3 or Azure SQL | **No** — skipped, see below |
| Data path | MapReduce, across the cluster | MapReduce, across the cluster | Vendor agents | Go tier: one node. Spark tier: across DataNodes |
| Cloud targets | Via filesystem connectors | Yes | Yes — a primary focus | S3, ADLS Gen2, GCS, incl. WORM |
| Table-format lakes | N/A | N/A | N/A | Iceberg snapshot-log replication (Go tier) |
| Licence | Apache 2.0 | Proprietary | Proprietary | BSL 1.1: free under 50 employees and US$50M revenue, commercial above |
| Platform requirement | Hadoop | Cloudera subscription | Cirata licence | Any Hadoop 3.x + ZooKeeper |
| Support | Community | Vendor | Vendor | Community |
| Maturity | ~15 years | Mature | Mature | Early access |

The two models trade differently, and it is worth seeing the trade whole.
Cloudera's Hive ACID path is a `DUMP` on the source into an HDFS staging
directory, then a `LOAD` on the target, with incremental dumps driven by
metastore events — the same signal Artio DR reads. That staging round-trip
costs capacity on the source and an extra write and read of the data, and it
is also what makes transactionally consistent ACID replication possible.
Artio DR applies changes straight to the target, staging no intermediate copy
of the data (it writes under a temporary name on the target for atomicity,
then renames) — and it does not replicate ACID tables. Same trade, seen from
either side.

The rows for other products come from their published documentation as of
August 2026, not from a benchmark we have run against them. Check them against
the current vendor docs before relying on the comparison — in particular
[Cloudera's Replication Manager support matrix](https://docs.cloudera.com/cdp-private-cloud-upgrade/latest/release-guide/topics/cdpdc-compatibility-matrix-bdr.html)
[Cloudera's Hive ACID replication limitations](https://docs.cloudera.com/cdp-private-cloud-base/7.1.9/replication-manager/topics/rm-dc-hive-on-tez.html),
[Cirata's metadata migration docs](https://docs.cirata.com/live-data-migrator/docs/3.0/migrate-metadata/),
and [Cloudera on encryption keys and zones](https://docs-archive.cloudera.com/documentation/enterprise/5-14-x/topics/sg_hdfs_encryption_keys_zones.html)
for the `distcp` behaviour described under encryption below.

## What it does well

- **Recovery point is set by how fast changes can be applied, not by a scan
  interval.** Change detection costs one event, not a namespace listing. The
  floor is the configured delay window: on the Java tier `delay.windowMs`, on
  the Go tier `eventSource.delayWindowMs`, which is optional and off by
  default (zero applies each batch as it is read).
- **Metadata and data move together, from one stream.** HDFS mutations and HMS
  notifications are correlated into ordered path groups, so a partition's files
  and its metastore entry land coherently — and a database arrives as a whole.
  The policy-based model splits that: Cloudera requires a Hive ACID policy for
  a database to *complete* before the external-table policy for that same
  database is created, so its managed and external halves represent different
  points in time, and an operator owns the ordering per database. Weigh that
  against the ACID exclusion above — Artio DR carries fewer table types, but
  what it carries moves as one stream.
- **No vendor platform underneath.** Vanilla Hadoop 3.x. No Cloudera Manager,
  no proprietary agents, no per-node licence.
- **Cloud targets are first class**, not a filesystem shim: multipart upload,
  ADLS Gen2 atomic DFS rename, and WORM mode for immutability-locked buckets
  with point-in-time restore (`WormRestoreTool --as-of-txid`).
- **Kerberos is properly handled.** Pure-Go SASL/GSSAPI with no cgo or
  libkrb5 — the binary stays static. Verified against a live kerberized
  metastore at all three `hadoop.rpc.protection` levels, over both Kerberos
  tickets and Hadoop delegation tokens, alongside a Java client as a control.
  Encryption zones, key-disjoint KMS, and EDEK decryption are supported.
- **Each sink can take a different tree.** A sink may carry its own filter, so
  one warehouse path replicates to Azure, another to GCS, and both also to the
  DR cluster — three sinks, two narrowed, one left open. Sinks overlap freely,
  which is how a tree goes to object storage for archival and to a DR cluster
  for failover at the same time. A rename that moves a file between trees
  reaches the sinks on both sides, so the one losing the file learns it left.
- **One filter, applied everywhere.** Live streams, FSImage seeding, edit-log
  replay, and `distcp` rescue consult the same glob filter, so an event
  excluded by one path is excluded by all.
- **Separate KMS per site.** See below — this is the capability most worth
  understanding before you compare on anything else.
- **Instrumented for Prometheus**, with a Grafana dashboard and alerting rules
  in `artio-dr-deploy/`. Both tiers publish the same metric names, so one
  dashboard covers whichever is running: replication lag, batch throughput and
  duration, bytes per sink, copy-task outcomes. Counters are published at zero
  from startup, so a quiet daemon reads as quiet rather than as "No data".

### Encryption with a different key on each site

Holding the same encryption-zone key at both sites defeats much of the point of
a DR copy: whoever takes the primary's KMS can read the DR data too. Keeping
the keys disjoint is the posture you want, and it is the case the tooling
handles worst.

`distcp` gives you two options, and neither is both fast and isolated. Copying
through `/.reserved/raw` moves the encrypted bytes and the EDEK untouched,
which needs no key access and skips decrypt/re-encrypt — but only works when
both zones use the *same* key. Copy between zones with *different* keys and the
data is decrypted and re-encrypted, so the block checksums no longer match;
Cloudera's guidance is `-skipcrccheck` with `-update`, after which integrity
verification is a file-size comparison.

Artio DR treats two KMS instances as the normal case. The primary and each sink
carry their own KMS endpoint and SPN:

```yaml
primary:
  kmsUrl: https://primary-kms.example.com:16000/kms
  kmsSpn: HTTP/primary-kms.example.com
sinks:
  - copy:
      kmsUrl: https://dr-kms.example.com:16000/kms
      kmsSpn: HTTP/dr-kms.example.com
      requireEncryption: true
```

Reads decrypt the primary NameNode's EDEK through the primary KMS. Writes let
the DR NameNode issue an EDEK under the DR zone's own key, decrypted through
the DR KMS. Neither key leaves its own site, and no configuration asks you to
copy one across.

The KMS answers with data encryption keys, so `kmsUrl` must be `https`, with
the certificate and host name verified, and a redirect to plain http is
refused. Plain http is accepted only to a loopback address, for development,
with `ARTIO_ALLOW_LOOPBACK_HTTP=1` (or `--allow-loopback-http`), and the
daemon warns when it is used. The Java daemon applies the same rule to
`vault.addr`.

A file that is encrypted on the primary is never written to DR as plaintext
unless the sink says so. Before the first byte is written, the copy checks
that the file created for it on DR is inside an encryption zone; when it is
not, that file is refused with an error naming it and
`artio_dr_copy_refused_plaintext_total` counts it. The daemon keeps running
and the batch retries, so creating the missing zone is enough to recover.
`allowPlaintextCopy: true` on a sink turns the check off, for a DR site meant
to hold plaintext. Configs written before this guard existed, including those
that say `requireEncryption: false`, load unchanged and get the guard.

`requireEncryption: true` (Go tier) is stricter: it fails file creation for
*every* file the DR NameNode places outside a zone, encrypted on the primary
or not. `expectedEzKey` goes further and fails the write when the zone's key
name is not the one named — proving the target is the *intended* zone, so a
DR zone rebuilt against the primary's key cannot pass as key-disjoint. The
Spark tier reads `expectedEzKey` from `hadoop.artio.dr.sink.expectedEzKey`,
applies it to every encrypted source file, and also checks it once up front
against `ezCheckPath`.

HDFS-to-HDFS copies are verified by length by default: after the write closes,
the bytes that landed are compared with the bytes read, and a mismatch fails
the operation and removes the partial file. Block checksums cannot serve on a
key-disjoint copy — the ciphertext differs by design, which is why `distcp`
needs `-skipcrccheck` there — so `verify: sha256` on the sink adds a content
check that can: the source is hashed as it streams, the landed file is read
back through the DR KMS, and the two plaintext SHA-256s must match. That costs
one extra read of every file, which is why it is not the default. See
[Copy verification](#copy-verification).

## Copy verification

Every copy is checked before it is committed, and what the check is depends on
the target. Set it per sink with `verify:` under `copy:`.

| Target | Default | What the default checks | `verify: sha256` adds |
|---|---|---|---|
| S3 / S3-compatible | `checksum` | Each request carries Content-MD5, which the store verifies on receipt; the ETag the store returns is then compared with the MD5 of what was sent (single PUT), each part's ETag with the part's MD5, and the completed upload's ETag with the MD5-of-part-MD5s. Skipped where the ETag is not an MD5 (SSE-KMS, SSE-C) | A read-back of every object, compared by SHA-256 with the source stream |
| GCS (JSON API) | `checksum` | Each request carries a CRC32C the store verifies; the crc32c and md5Hash GCS reports for the stored object are compared with the ones computed while sending | As above |
| ADLS Gen2 | `checksum` | Each block carries Content-MD5; the Content-MD5 Azure returns for each blob and block is compared with the one sent | As above |
| HDFS | `length` | Bytes landed against bytes read; HDFS's write pipeline checks chunk CRCs as data arrives | A read-back of the landed file through the DR KMS, compared by SHA-256 of the plaintext |

`checksum` costs nothing: the value compared is in the response the write
already returns. `verify: none` on an object store skips that comparison
(the request-side digest is still sent and checked by the store), for an
S3-compatible store whose ETags are hex but not MD5. HDFS sinks do not offer
`checksum`: HDFS block checksums are computed over ciphertext and depend on
block size, so between zones with different keys they differ for identical
data. The SHA-256 of each WORM object is also written to the WORM journal,
so a restore can check what it reads.

### WORM journal integrity

In WORM mode the journal is the only record of a delete or a rename, so its
lines are chained with HMAC-SHA256 and every journal object ends with a seal
line that names the object and counts its entries. The key is a secret of its
own, held in the vault and never one of the storage credentials the sink
writes with: whoever can write the journal objects cannot re-sign an edit.

- **Go daemon:** `ARTIO_DR_JOURNAL_HMAC_KEY_FILE` names a file (mode 0400 or
  0600, rendered by the vault agent) holding at least 32 bytes. A WORM sink
  does not start without it, or with a key equal to one of its storage
  credentials.
- **Java/Spark engine:** `hadoop.artio.dr.sink.wormJournalHmacKey` on the
  WORM sink, written as a `vault:<path>#<field>` placeholder. Same rules,
  checked when the config loads.
- **Verifying:** `artio-drd verify-journal <journal.jsonl>...` (journals
  downloaded from the store, keeping their object names) and
  `WormRestoreTool --journal-key-file <path>` both refuse an empty journal, a
  journal without its seal or with lines after it, an edited, inserted,
  removed or reordered line, a journal renamed to another object, and one
  sealed under another key. The restore tool verifies every journal before it
  plans or restores anything, and a directory with no journals is refused.
  Both tiers write the same format, so either verifies the other's journals.

What the key does and does not give: it makes the journal tamper-evident to
anyone who holds the key. It does not stop a writer from deleting a whole
journal object or, on a plain filesystem target (HDFS, a POSIX mount), from
rewriting a read-only file it owns — mode 0444 is no barrier to its owner. The
tamper-proof control is the store's: S3 Object Lock in compliance mode (or an
Azure immutable blob policy, a GCS locked retention policy) over both the data
prefix and the journal prefix.

The Iceberg replicator uses the same object-store clients, so its copies get
the `checksum` comparison too. The Java/Spark tier hashes the source while
copying and, with `-Dartio.dr.verifyAfterCopy=true` on the executors, reads
the target back and compares SHA-256.

## Core principles

1. **DR is a filtered mirror, filter-consistent across all ingestion paths.**
   With no filter configured, behaviour reduces to an exact mirror.
2. **The delay window orders, it never filters.** Filtering happens upstream of
   the buffer. The buffer is the Java engine's; the Go daemon orders through
   the metadata-after-data gate instead.
3. **Accidental deletes are HDFS snapshot's problem**, not DR's.
4. **Control plane on edge nodes, data plane on DataNodes** — for the Spark
   tier, the edge NIC carries RPC only.
5. **Spark jobs are bounded, not long-running** — self-terminating 30-minute
   windows, `sc.parallelize` + `mapPartitions` rather than Structured
   Streaming.

## Project structure

```
artio-dr/
├── artio-drd/                     # Go continuous engine (primary path)
├── artio-dr-common/               # Shared model (Watermarks, HmsEvent,
│                                  #  HdfsEvent, CopyCompletion, BatchOutcome)
├── artio-dr-core/                 # Java control plane (Java 17)
│   ├── daemon/                    # Entry point, config, lifecycle
│   ├── ha/                        # ZK leader election
│   ├── state/                     # ZK + JDBC state stores
│   ├── source/                    # Inotify + JN reader, HMS event stream
│   ├── stream/                    # Event correlator
│   ├── delay/                     # Delay buffer, path sequencer
│   ├── dispatch/                  # SparkCopyDispatcher
│   ├── audit/                     # Async audit writer (see limitations)
│   ├── sink/                      # Copy + metadata sinks (HMS/Glue/Manifest)
│   ├── catchup/                   # FSImage seed / edit-log replay / distcp
│   ├── metrics/                   # Prometheus instrumentation
│   └── admin/                     # HTTP admin endpoints
├── artio-dr-spark/                # Spark-side copy sinks (Scala)
└── artio-dr-deploy/               # Config, runbook, Grafana, alerts, systemd
```

## Checks

```bash
ci/check.sh
```

gofmt, vet, build and `go test -race` over every module in the repository,
plus what the repository has beyond Go. It prints, on success, the list of
things it does not cover — the live databases, the cloud accounts, the
fuzzers beyond their seed corpus. A gate that quietly covers less than the
reader assumes is how a guarantee turns back into a habit.

`ci/check.sh` builds offline (artio-drd's dependencies are vendored) but
reads one file from GitHub: artio-ingest's `docs/proxy-conformance.json`,
which `docs/proxy-conformance.json` here must equal (set
`ARTIO_INGEST_PROXY_VECTORS_REF` to compare against another ref). An
unreachable upstream fails the check. The Maven build CI runs beside it
needs Maven Central.

### What CI runs

Every push and pull request (`.github/workflows/ci.yml`): `ci/check.sh`, the
Maven build, a check that the vendored modules match `go.mod`, the
metastore compatibility run (see
[Hive metastore versions](#hive-metastore-versions)), and the platform runs
in [Supported platforms](#supported-platforms): the copy engine on Spark
3.5.4 and 3.5.8 (its tests against each, then the daemon dispatching to
real Spark clusters), ZooKeeper 3.8.1 for both tiers, and the secure cluster
at the floor's Hadoop 3.1 and Hive 3.1 (`secure-hadoop/run.sh cdp-floor`). The Go job starts three
object-store emulators first — Azurite, fake-gcs-server and an S3 server
(versitygw, with the credentials `s3_minio_test.go` uses) — and then re-runs
the object-store packages verbosely, failing if any of their tests skipped
because an emulator did not answer.

Not run in CI: the Go daemon's Kerberized HMS and HDFS acceptance on Hive
4.2.1 and Hadoop 3.4.3
(`artio-drd/integration/secure-hadoop/run.sh`; `ci/hms-acceptance.sh` runs it
together with the compatibility run), a Hive Metastore for the Go tests
(`ARTIO_HMS_ADDR`), the Parquet and Avro fixture tests that read a file named
by `ARTIO_TEST_PARQUET` or `ARTIO_TEST_AVRO`, and real cloud accounts (S3,
GCS, Azure); the emulators stand in for the last.

## Build

Requires **JDK 17**, the only Java Artio builds for and runs on. Hadoop's `UserGroupInformation` calls
`Subject.getSubject`, which throws on JDK 24+ since JEP 486 removed the
Security Manager.

```bash
mvn clean package
cd artio-drd && go test ./... && go build -o bin/artio-drd ./cmd/artio-drd
```

Produces a shaded JAR at `artio-dr-core/target/artio-dr-core-0.1.0-all.jar`.

## Run

```bash
java -jar artio-dr-core/target/artio-dr-core-0.1.0-all.jar \
    /etc/artio-dr/artio-dr.yaml
```

Or install the systemd unit from `artio-dr-deploy/systemd/`. The daemon is
continuous and systemd-managed — do not restart it on a schedule.

### Secrets

Every secret the daemons read from outside their config — the AWS secret key
and session token, the Azure account key, SAS and client secret, a `${NAME}`
credential expanded into an `artio-drd iceberg` config, the Java daemon's admin
token and a `${NAME}` audit database password in `artio-dr.yaml` — is read from a file named by `NAME_FILE`: owned by the service user,
mode `0400` or `0600`, as a Kubernetes secret (`defaultMode: 0400`), a Docker
Compose secret or systemd's `LoadCredential=` provides it. The plain variable
`NAME` is refused at startup with a message naming `NAME_FILE`.

To accept the plain variable anyway, opt in with `-allow-env-secrets` (both
`artio-drd run` and `artio-drd iceberg`, and the Java daemon) or
`ARTIO_ALLOW_ENV_SECRETS=1`; each variable read that way is warned about once.
`-require-secret-files` and `ARTIO_REQUIRE_SECRET_FILES=1`, the switches Artio
Keyring and Artio Custody take, are accepted as aliases of the default and win
over the opt-in when both are set. A value that is not a boolean is an error.

| Secret | File form |
|---|---|
| AWS secret key, session token | `AWS_SECRET_ACCESS_KEY_FILE`, `AWS_SESSION_TOKEN_FILE` |
| EKS/ECS container credentials token | `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` (what EKS Pod Identity already sets) |
| Azure account key, SAS, client secret | `AZURE_STORAGE_KEY_FILE`, `AZURE_STORAGE_SAS_TOKEN_FILE`, `AZURE_CLIENT_SECRET_FILE` |
| Admin API token (both daemons) | `ARTIO_DR_ADMIN_TOKEN_FILE`, or `admin.tokenFile` |
| Java daemon metrics scrape token | `ARTIO_DR_METRICS_TOKEN_FILE`, or `metrics.tokenFile` |
| Java daemon audit database password, written as `${NAME}` in `artio-dr.yaml` | `NAME_FILE`, e.g. `ARTIO_DR_DB_PASSWORD_FILE` |
| `${NAME}` in an `iceberg` config | `NAME_FILE` for every `NAME`; required for a name holding a password, secret, token, credential or key |

Identifiers stay plain variables: `AWS_ACCESS_KEY_ID`, `AZURE_TENANT_ID`,
`AZURE_CLIENT_ID`, and `GOOGLE_APPLICATION_CREDENTIALS`, which is already a
path to a key file.

What this cannot reach: a variable read by something other than Artio's own
code. The Java engine's Hadoop, S3A and JDBC clients, Spark executors, and any
cloud CLI started beside the daemon read their own variables, and nothing here
sees them; keep those in their own credential files (`core-site.xml` credential
providers, a keytab, Vault placeholders in `artio-dr.yaml`).

### Admin and observability endpoints

- `GET  /health`       — daemon health snapshot (JSON)
- `POST /admin/resign` — planned leadership handoff (active node only)
- `GET  /metrics`      — Prometheus scrape: the Java daemon serves it on its
  own listener (`metrics.port`, 9090 by default); the Go daemon serves it on
  the admin listener
- `GET  /admin/readiness` — per-dataset recovery readiness (Go daemon; see
  [Recovery readiness](#recovery-readiness))

### Checking a fleet

`artio-drd verify` is a one-shot check: it exits `0` when every instance is
healthy and one reports `ACTIVE`, `1` when the fleet is unhealthy, and `2` on
a bad invocation. Schedule it however you schedule one-shot jobs. Against an admin API off
loopback, pass `--token-file` (and `--ca-file`, or a client certificate with
`--cert-file`/`--key-file`); see [Admin API security](#admin-api-security).

```bash
artio-drd verify \
  --health-url http://artio-dr-1.internal:8080/health \
  --health-url http://artio-dr-2.internal:8080/health
```

### Recovery readiness

A current watermark proves the stream has been read, not that the DR site can
serve a given dataset. The Go daemon keeps streaming past what it cannot
replay — functions, constraints, statistics, vendor events — and past Hive
ACID tables; authorization policies live in the customer's Ranger and are
never replicated. Recovery readiness reports, per declared dataset, everything
between "caught up" and "ready", and gates promotion on it. Streaming is
unchanged.

Declare the datasets and what each needs:

```yaml
artio:
  dr:
    readiness:
      maxMetadataLagMs: 60000        # beyond this the stream is not "caught up" (default 60 s)
      reconcileIntervalMs: 3600000   # optional: the active daemon reconciles every dataset hourly
      datasets:
        - name: ledger
          database: finance
          tables: [entries, "acct_*"]  # globs; omit for the whole database
          require:
            reconciliation: true
            reconciliationMaxAgeMs: 86400000
            authorizationAttestation: true
            toleratedEventTypes: [UPDATE_TABLE_COLUMN_STAT]
```

Every declared dataset gates the overall verdict; there is no
"non-critical" dataset whose blockers leave the gate READY. To promote
without one, waive its blockers (recorded with who and why) or gate on the
datasets you name with `readiness check --dataset`.

A dataset is **ready** when nothing blocks it:

| Blocker | When | How it clears |
|---|---|---|
| `unsupported:<EVENT_TYPE>` | an in-scope event of that type was skipped; the report gives the count and the last occurrence (event ID, object, time) | apply the change to the DR metastore and waive it; or list the type under `toleratedEventTypes` if the dataset never needs it |
| `excluded` | a table of the dataset is a Hive ACID table, or the replication filter leaves it (or its database) out — whether a stream event, the daemon's inventory of the primary or the latest reconciliation found it | bring it into scope, or waive it |
| `inventory` | the dataset's tables on the primary metastore could not be listed (no `primary.hms`, or it failed), so an excluded or Hive ACID table cannot be ruled out | restore access to the primary metastore; no waiver covers it |
| `reconciliation` | the latest reconciliation failed (always), its stored record cannot be read in the current format ("reconcile required"; no waiver covers it), or a required one is missing or older than its maximum age | fix the mismatches and reconcile again |
| `authorization` | an attestation is required and none is recorded, the latest says `not-restored` or is dated in the future, or it is older than its maximum age | restore the policies with Ranger's export and import, then attest |

Each blocker comes with its action. Skipped and excluded items are written to
ZooKeeper before the HMS checkpoint moves past them, so they survive a
restart and a failover, and a standby reports what the active recorded.

Stored state is read strictly, in the Go and the Java daemon alike: a key
the current format does not define, a missing watermark position, or data
after the document is an error, never a field read as empty. A stored
reconciliation in any other shape (for example one written before skipped
tables were recorded as `skippedTables`) is a failed run naming why and
that a reconcile is required; reconciling the dataset replaces it, and other
datasets' records are left as stored. Any other readiness document in
another shape makes the report an error, so the gate is NOT READY. The
`readiness check` gate reads the daemon's report the same way.

**Reconciliation** compares the dataset on the DR metastore with the primary:
every table present on both and of the same type, partition counts, file
counts under each table's location (one `getContentSummary` per side, when the
sink carrying the metadata is an HDFS sink and both locations are on HDFS),
and the `current-snapshot-id` of Iceberg tables. It reads metadata only. A
mismatch is re-checked once after a settle delay, so a change still in flight
is not reported as divergence. A table it does not compare — a Hive ACID
table, one outside the filter, one dropped while it ran — is listed as not
compared and blocks the dataset as `excluded`, so a Hive ACID table that
existed before replication began, and so never produced an event, is still
found and still blocks. A daemon with no dataset declared is not ready:
nothing has been judged.

**Inventory.** Each report lists every table of each dataset on the primary
metastore (cached for a minute): globs are expanded, and a whole-database
dataset covers every table, so each table is checked against the
replication filter exactly as a named one is, and a Hive ACID table that
existed before replication began blocks at the first check, not only once a
reconciliation has run. The tables listed are in the report under
`inventory`. `readiness waive --condition excluded` lists the primary the
same way, so its waiver covers the tables found there.

**Clock skew.** A waiver, attestation or reconciliation dated more than
5 minutes ahead of the clock is refused as invalid when it is written; one
already on record is named in the blocker and never counted. Read as given,
a waiver dated ten years ahead would waive today, and an attestation dated
ahead would satisfy any maximum age.

**Authorization** is the customer's system. Artio never reads or writes
Ranger; `attest` records what the operator states, who stated it and when.

**Waivers** let an operator promote a dataset despite a blocker. Each records
who and why, expires (`--expires` is required, at most 90 days), can be
revoked, and never hides the blocker: the report lists it as waived beside
the waiver. Each covers what was on record when it was given and nothing
later: a waiver of skipped events covers the events recorded then, one of
excluded tables those tables, one of reconciliation that reconciliation run,
one of authorization that attestation (or its absence). A later event, a
newly excluded table, a new reconciliation run or a new attestation is
judged on its own.

```bash
artio-drd readiness reconcile artio-dr.yaml --dataset ledger
artio-drd readiness attest artio-dr.yaml --dataset ledger --status restored \
  --by "sec-admin" --note "Ranger policies imported" --reference CHG-1042
artio-drd readiness waive artio-dr.yaml --dataset ledger \
  --condition unsupported:CREATE_FUNCTION --by "dba" --reason "function recreated on DR" \
  --expires 72h
artio-drd readiness unwaive artio-dr.yaml --id <waiver-id> --by "dba" --reason "..."

# The promotion gate: exit 0 only when the active daemon's stream is caught up
# and every declared dataset (or each --dataset named) is ready. With no
# dataset declared it is NOT READY, unless --allow-empty gates on the stream
# alone.
artio-drd readiness check \
  --readiness-url https://dr-1.example.com:8080/admin/readiness \
  --readiness-url https://dr-2.example.com:8080/admin/readiness \
  --token-file /etc/artio-dr/admin-token --ca-file /etc/artio-dr/ca.pem
```

The commands that write open the daemon's ZooKeeper namespace with its
`digestAuth` and never stand for leader election. `GET /admin/readiness`
returns the full report, with status 200 when ready and 503 otherwise.
Metrics: `artio_dr_recovery_ready` (stream caught up and every declared
dataset ready), and per dataset `artio_dr_dataset_ready{dataset}`,
`artio_dr_dataset_blockers{dataset}` and
`artio_dr_dataset_waived_blockers{dataset}`.

Recovery readiness is the Go daemon's; the Java daemon does not report it.

### Admin API security

Both daemons bind the admin API to loopback by default. Bound to any other
address, the daemon refuses to start unless the API is served over TLS and
every client authenticates, with a bearer token from an owner-only file or a
client certificate (mutual TLS). With a token configured, every admin
endpoint requires it, `/health` included (on the Go daemon, `/metrics` too).

```yaml
artio:
  dr:
    admin:
      httpPort: 8080
      bindAddress: 0.0.0.0
      tokenFile: /etc/artio-dr/admin-token      # or ARTIO_DR_ADMIN_TOKEN_FILE
      tls:                                      # Go daemon: PEM files
        certFile: /etc/artio-dr/admin.crt
        keyFile: /etc/artio-dr/admin.key
        clientCaFile: /etc/artio-dr/clients-ca.pem   # optional: mutual TLS
```

The Java daemon takes PKCS#12 stores instead: `admin.tls.keyStore` and
`keyStorePasswordFile`, and for mutual TLS `trustStore` and
`trustStorePasswordFile`. `artio-drd readiness check` and `artio-drd verify`
take `--token-file`, `--ca-file` and `--cert-file`/`--key-file`, and refuse a
plain-http URL that is not loopback.

### Metrics endpoint security

The Java daemon's Prometheus endpoint is a separate listener under the same
rule: it binds loopback by default (`metrics.bindAddress`, or
`ARTIO_DR_METRICS_BIND`), and on any other address it refuses to start
unless it serves TLS and the scraper authenticates, with a bearer token
(`metrics.tokenFile`, or `ARTIO_DR_METRICS_TOKEN_FILE`) or a client
certificate. With a token set, every scrape must present it. The Go daemon
serves `/metrics` on its admin listener, so the admin API's TLS and token
cover it.

```yaml
artio:
  dr:
    metrics:
      port: 9090
      bindAddress: 0.0.0.0
      tokenFile: /etc/artio-dr/metrics-token    # or ARTIO_DR_METRICS_TOKEN_FILE
      tls:
        keyStore: /etc/artio-dr/metrics.p12
        keyStorePasswordFile: /etc/artio-dr/metrics.p12.pass
        # trustStore: /etc/artio-dr/scrapers.p12          # mutual TLS
        # trustStorePasswordFile: /etc/artio-dr/scrapers.p12.pass
```

A Prometheus job that scrapes it with the token:

```yaml
scrape_configs:
  - job_name: artio-dr
    scheme: https
    authorization:
      credentials_file: /etc/prometheus/artio-dr-metrics-token
    tls_config:
      ca_file: /etc/prometheus/artio-dr-ca.pem
    static_configs:
      - targets: ['dr-1.example.com:9090', 'dr-2.example.com:9090']
```

With mutual TLS instead, drop `authorization` and give Prometheus its client
certificate:

```yaml
    tls_config:
      ca_file: /etc/prometheus/artio-dr-ca.pem
      cert_file: /etc/prometheus/scraper.crt
      key_file: /etc/prometheus/scraper.key
```

For the Go daemon, point the job at the admin port (8080 by default) with
the admin token or client certificate.

### Proxies

Both daemons follow one proxy rule, artio-ingest's
[docs/PROXY.md](https://github.com/XogtaTech/artio-ingest/blob/main/docs/PROXY.md),
for every HTTP client: Vault, the KMS, the cloud stores and their catalogs,
the admin and health checks. [`docs/proxy-conformance.json`](docs/proxy-conformance.json)
is the rule as test vectors, a copy of artio-ingest's that `ci/check.sh`
diff-checks; the Go and JVM implementations both pass every case.

An `https` destination uses `HTTPS_PROXY`, an `http` one `HTTP_PROXY`
(`HTTP_PROXY` never carries an https destination; `ALL_PROXY` is not read).
Each is read upper case first, an empty value is unset, and both spellings
set to different values stops startup. `NO_PROXY` takes `*`, a name (itself
and names under it), `.name` or `*.name` (names under it only), an address,
a CIDR, and a name or address with `:port`, the port honoured; a malformed
entry stops startup, naming the variable and the entry's position. An https
destination is reached through the proxy's `CONNECT` tunnel; TLS is end to
end and verified against the destination's name, never the proxy's. Always
reached directly, whatever the variables say: loopback, link-local and
metadata addresses (`169.254.0.0/16`, so the ECS/EKS credentials endpoint
`169.254.170.2`; `fe80::/10`, `fd00:ec2::254`, `fd00:ec2::23`,
`metadata.google.internal`) and the in-cluster Kubernetes API
(`KUBERNETES_SERVICE_HOST`, `kubernetes.default`, `kubernetes.default.svc`
and names under it), however an address is written: a host of one to four
numeric parts is read as `inet_aton` reads it (`2852039166`, `0xa9fea9fe`,
`0251.0376.0251.0376` and `169.254.43518` are all `169.254.169.254`), and an
address in the NAT64 prefix `64:ff9b::/96` as the IPv4 address it embeds. A value that is not usable stops the daemon at startup,
naming the variable and never repeating the value. A proxy in use is warned
once per process and recorded as `http://host:port`, credentials shown as
`REDACTED` (both as `https:<a> http:<b>` when the two differ).

- **Go daemon.** Every client takes its proxy from one place
  (`internal/proxyenv`); proxy schemes `http`, `https`, `socks5`,
  `socks5h`. The proxy is recorded as `proxy` (or `null`) in every readiness
  report (`/admin/readiness`, `readiness check --json`) and in the health
  snapshot `verify --evidence-out` writes.
- **Java daemon.** The JVM reaches a proxy over `http://` only; another
  scheme stops startup. The JDK's clients ask the default proxy selector, so
  at startup the rule itself becomes that selector, unless the JVM was given
  `-Dhttps.proxyHost` or `-Dhttp.proxyHost` (`-D` wins). The variables also
  become `https.proxyHost`, `https.proxyPort`, `http.proxyHost`,
  `http.proxyPort` and `http.nonProxyHosts` where unset, for libraries that
  read those properties themselves; a `NO_PROXY` entry that pattern
  language cannot say (a port, a CIDR off an octet boundary, an IPv6 range)
  is left out there and warned. The Java daemon keeps no run evidence; the
  proxy is logged once as `event=proxy proxy=...` (or `proxy=none`). The
  Spark copy carries the variables to its executors
  (`spark.executorEnv.HTTPS_PROXY` and `HTTP_PROXY`, without credentials,
  and `spark.executorEnv.NO_PROXY`, unless you set them), where the rule is
  applied again and sets the s3a (`fs.s3a.proxy.host`, `fs.s3a.proxy.port`)
  and gcs (`fs.gs.proxy.address`) connectors' options to the proxy it picks
  for the store's endpoint, unless the sink's Hadoop properties set them.
  The JDK sends no proxy credentials taken from a URL: for a proxy that
  requires them, give the JVM the JDK's own proxy authentication (and the
  connectors their `fs.s3a.proxy.username`/`password` options).

### Strict configuration

Both daemons refuse a key they do not know, naming it (`artio.dr.readines`,
`artio.dr.sinks[0].copy.requireEncrytion`), rather than ignoring it and
leaving the setting at its default. The same holds for `artio-drd iceberg`
configs. Every config shipped in this repository is loaded strictly by the
tests (`artio-dr*.yaml` by the Java engine's, `artio-drd*.yaml` by the Go
daemon's), so the examples cannot drift from what the daemons accept.

### Paths from the primary

A path that arrives from the primary (an inotify event, an edit-log record,
a metastore location) becomes a DR path only as a list of segments; it is
never cleaned. A `..`, `.` or empty segment, a separator, backslash or
control character, any of those behind one percent-decode, or a second layer
of percent-encoding is refused, by both engines alike. Delete, overwrite,
rename and attribute changes apply only strictly beneath the configured
target root (`targetRoot`, an object sink's `prefix`), never to the root
itself. An object sink keys only paths under its `sourcePrefix`, with
exactly its scheme and authority.

Metastore locations are rewritten only at a segment boundary: with
`sourcePrefix: hdfs://nn:8020/warehouse`, `hdfs://nn:8020/warehouse-evil/t`
is another directory and stays as it is. `locationMode: RELATIVE` strips
only the authorities in `stripAuthorities`, each compared whole, so list
every spelling the metastore holds (`nn:8020` and `nameservice1`); the Go
daemon defaults the list to `primary.namenode`'s authority. A metadata event
whose owned location fails these checks is skipped as `unsafe-location` and
recorded for [recovery readiness](#recovery-readiness), not replayed.
The Iceberg replicator rewrites the locations in metadata files, manifest
lists and manifests by the same rule; a table that names an unsafe owned
location is skipped as `unsafe-location`, recorded in its state file, and not
committed ([docs/ICEBERG-REPLICATION.md](docs/ICEBERG-REPLICATION.md)).

## Supported platforms

The floor is **Cloudera Base on premises 7.3.1 SP3** (build 7.3.1.500 or
later), on Java 17, and DR is tested up to **7.3.5.0**, the newest release:

| Component | 7.3.1 SP3 (7.3.1.500+) | 7.3.5.0 |
|---|---|---|
| Hadoop | 3.1.1 | 3.4.2 |
| Hive | 3.1.3000 | 3.1.3000 |
| Spark 3 | 3.5.4 | 3.5.8 |
| Impala | 4.4.0 | 4.5.0 |
| Iceberg | 1.5.2 | 1.10.1 |
| Parquet | 1.12.3 | 1.16.0 |
| ORC | 1.8.3 | 2.0.3 |
| Kafka | 3.4.1 | 3.9.2 |
| ZooKeeper | 3.8.1 | 3.8.5 |

Cloudera's binaries are not public, so each component DR talks to is tested
against the Apache release Cloudera's is built from, in Docker, by the checks
named below; all of them run in CI. The Hive 3.1 metastore and Hadoop 3.1
HDFS are what the floor itself ships, so DR keeps speaking to them: the
metastore client sends only calls a Hive 3.1 server serves (`HmsClient`).

| Component | Tested against | Check |
|---|---|---|
| HDFS, KMS | Hadoop 3.1.4 (the newest 3.1) and 3.4.3; Kerberos, encryption zones, `hadoop.rpc.protection` and `dfs.data.transfer.protection` at `privacy` | `secure-hadoop/run.sh cdp-floor` |
| Hive Metastore | Hive 3.1.3 (and 4.2.1), plain and Kerberos; on kerberized Hadoop 3.1.4 | `hms-compat/run.sh`, `secure-hadoop/run.sh cdp-floor` |
| Iceberg on the metastore | Iceberg 1.5.2 tables in Hive 3.1.3, replicated and read back with Iceberg 1.5.2 | `hms-compat/run.sh` |
| Spark | Spark 3.5.4 and 3.5.8, driver and executors on Java 17 | `spark-compat/run.sh` |
| ZooKeeper | ZooKeeper 3.8.1, both tiers | CI `zk-compat` |
| JDK | 17 only: every daemon, client, executor, metastore and Hadoop server in these checks runs on Java 17 | all of the above |

DR runs on **JDK 17** and needs no Python on cluster hosts; where the
platform runs Python, it is **Python 3.11**, the only Python 7.3.1 SP3
supports.

**Not supported: CDP 7.1.9 (every service pack) and 7.3.1 before SP3.** CDP
7.1.9 ships Impala 4.0, and both ship Spark 3.4 or older, which the copy
engine is no longer built for. Upgrade the cluster to **7.3.1 SP3
(7.3.1.500)** or later. Nothing Cloudera has deprecated or removed is
supported either: Java 8 and 11, Spark 2, Python other than 3.11, RHEL 7.9,
and PostgreSQL below 14 (for any PostgreSQL that backs a metastore or DR's
audit database).

Where each part runs (all on Java 17):

- **The Java daemon** (`artio-dr-core-*-all.jar`) runs in its own JVM on an
  edge node, on Java 17; nothing loads it into a cluster service's JVM. With
  Spark dispatch on it is the client-mode driver and puts the cluster's Spark
  jars on its classpath; Spark 3.5 runs on Java 17, with the `--add-opens` flags `spark-submit` adds (listed in
  `docker/test/Dockerfile.daemon`).
- **The copy engine** (`artio-dr-spark-*-all.jar`, with `artio-dr-common`) runs
  inside the cluster's Spark executors, which must run Java 17. It is
  compiled against Spark 3.5.4 and Scala 2.12.18 as `provided` and against
  Java 17's class library (`--release 17`); `artio-dr-common` is Java 17
  class files, and the Scala classes are the class files Scala 2.12 always
  writes (version 52), which Java 17 loads. Name it in the daemon's Spark
  conf (`spark.jars`) so the executors load it.
- **The Go daemon** (`artio-drd`) is a static binary with its own HDFS, KMS
  and metastore clients; it needs no Java.
- **The Hadoop and metastore clients in the daemon JAR** are Hadoop 3.4.3's
  and Hive 4.1.0's. Against Hadoop 3.1 NameNodes, DataNodes and KMS and a
  Hive 3.1 metastore they are tested at `privacy`, with inotify, encryption
  zones keyed per site, and metastore replay onto HDFS.

Iceberg tables in the metastore replicate as external tables: DR copies
their data and metadata files and replays the metastore's events (the
`metadata_location` parameter included). Iceberg's metadata files hold
absolute paths, so the replica reads at the DR site when the table's paths
resolve there to the DR copy: the same paths and nameservice ID on both
clusters (Cloudera Manager names every HA nameservice `nameservice1` by
default), with the metastore sink's `sourcePrefix` and `targetPrefix` set to
the same value.

## Requirements

- Java 17, Go 1.26 or newer (to build)
- Hadoop 3.1.1 or newer with HDFS inotify enabled; see
  [Supported platforms](#supported-platforms)
- Hive Metastore 3.1.x or 4.x, plain Thrift or Kerberos (SASL/GSSAPI), with
  notification log retention ≥ 72 hours. Source and target may run different
  releases; see [Hive metastore versions](#hive-metastore-versions)
- ZooKeeper 3.8.1 or newer (an existing Hadoop ensemble is fine)
- Spark 3.5.4 or newer 3.5 on YARN, with a dedicated `artio_dr` queue, for the
  Spark tier; executors on Java 17
- Cross-site link — 10 Gbps recommended above ~200 nodes

## Java dependencies

Versions are pinned once, in the parent POM's `dependencyManagement`.

| Artifact | Carries | Supplied by the cluster (`provided`) |
|---|---|---|
| `artio-dr-core-*-all.jar`, the daemon | Hadoop 3.4 client (`hadoop-common`, `hadoop-hdfs-client`, and the MapReduce and YARN APIs Spark's driver links against), the edit-log reader (`hadoop-hdfs`), the Hive 4.1 metastore client, Curator/ZooKeeper, Jackson, Logback | Spark, added to the classpath only when Spark dispatch is on |
| `artio-dr-spark-*-all.jar`, the copy engine | artio-dr-common, Jackson, SnakeYAML | Spark, Scala, Hadoop and the S3A/ABFS connectors |

Both JARs relocate Jackson to `com.xogtatech.artio.dr.shaded.jackson`, so
their release never meets the older one Spark puts on the classpath.
The metastore client is Hive 4.1's `hive-standalone-metastore-common`, which
also declares what a metastore server needs; the daemon is a client, and the
parent POM excludes those jars (the gRPC transport, HikariCP, Derby, ORC, its
LDAP and templating libraries, the dropwizard metrics reporters). Hadoop's
`reload4j` provides the log4j 1 API. `libthrift` is the current release
(0.25.0); Hive 4.1 is built against 0.16 and its binary protocol and Kerberos
SASL transport run unchanged on it. Notification bodies are read by the
daemon's own `HiveNotificationMessages` (Jackson 2 and Thrift's JSON
protocol), so neither Hive's Jackson 1 deserializer nor Jackson 1 is shipped.

The daemon's Hadoop client is unshaded: `hadoop-common` and
`hadoop-hdfs-client`, not Hadoop's `hadoop-client-api`/`-runtime` pair. The
shaded runtime bundles the libraries Hadoop depends on at the releases Hadoop
was built with (Jackson 2.12, Jetty 9.4.57, Guava 33.4, jline 3.9, Kerby
2.0.3, Commons Configuration 2.10), where no pin can reach them. Unshaded,
they resolve under the parent POM: Jackson 2.21, Guava 33.8, Kerby 2.1.2,
Commons Configuration 2.15, and Hadoop's relocated Guava from
hadoop-thirdparty 1.6.0. The parent POM drops what only a Hadoop server or
job runtime loads (the Jetty server and Jersey web stack, the YARN client,
the reload4j binding, Bouncy Castle, the SFTP filesystem, protobuf 2.5), so
the daemon carries no Jetty HTTP parser and no jline. The client speaks the
same RPC and SASL protocols to the cluster as before, from Hadoop 3.1
(Cloudera 7.3.1 SP3) onwards.

`ci/jar-advisories.sh` scans the built daemon JAR with Trivy and fails on any
advisory that has a fixed release; CI runs it on every change.

`mvn dependency:tree -Dscope=runtime -pl artio-dr-core` lists what the
daemon JAR carries; the shade plugin prints the same set as it builds.

## Hive metastore versions

Artio DR replicates from and to Hive 3.1 and Hive 4 metastores, in any
combination: a Hive 3.1 source can feed a Hive 4 target and the other way
round, over plain Thrift or Kerberos (SASL/GSSAPI), and either can feed AWS
Glue.

- **Calls.** The daemon's client is Hive 4.1.0's. Every metastore call DR
  makes goes through `HmsClient`, which issues only Thrift RPCs that Hive 3.1
  and Hive 4 both serve (`create_table`, `get_table_req`,
  `alter_table_with_environment_context`, `add_partitions_req`,
  `get_next_notification` and the rest), on the connection Hive's client
  opens, so Kerberos, delegation tokens, SSL and reconnects are Hive's own.
  `HmsClientTest` holds each call to the RPC list of Hive 3.1.3's metastore.
- **Notifications.** Hive 3.1 writes JSON (`json-0.2`); Hive 4 writes the same
  JSON gzipped and Base64-encoded by default (`gzip(json-2.0)`), or plain
  with `JSONMessageEncoder`. The event stream inflates each body once, so the
  location rewrite, the ACID guard and both replayers read JSON from either
  release.
- **Proof.** `artio-dr-core/integration/hms-compat/run.sh` runs Apache's own
  `apache/hive:3.1.3` and `apache/hive:4.2.1` images, each as a plain source,
  a plain target and a kerberized target, plus an MIT KDC and moto for Glue.
  Notifications written by each release's `DbNotificationListener` are
  replayed into every target: all eight event kinds (database, table and
  partition create, alter and drop), a second pass that must change nothing,
  and the drops; then each kerberized metastore's own log is read back over
  SASL. CI runs it on every pull request (`HIVE_RELEASES` picks other
  releases). The same run writes an Iceberg 1.5.2 table through HiveCatalog
  on Hive 3.1.3 and reads it back at a second site after replication.
  `artio-drd/integration/secure-hadoop/run.sh` runs the Go daemon's SASL
  transport against a kerberized Hive 4.2.1 metastore; with `cdp-floor` it
  runs both tiers' clients against a kerberized Hive 3.1.3 metastore on
  Hadoop 3.1.4 at `privacy` (in CI). `ci/hms-acceptance.sh` runs the first
  two.

## Forked dependencies

The Go daemon's HDFS client is a fork. Nothing else in this repository is
patched: the Java tier's Hadoop, Hive and Spark dependencies are stock
releases from Maven Central. One class of ours,
`org.apache.hadoop.hdfs.server.namenode.ArtioEditLogOpShim`, sits in a Hadoop
package so it can read edit-log op fields Hadoop keeps package-private; it is
our code, not a patched Hadoop class, and it fails to compile rather than
misbehave if a Hadoop release renames those fields.

| Dependency | Upstream base | Why it is forked | Exit condition |
|---|---|---|---|
| [`third_party/hdfs`](third_party/hdfs/PATCHES.md) | colinmarc/hdfs v2.12.0 (MIT; maintained as wgzhao/hdfs) | Upstream has no NameNode inotify API, which is how the daemon learns what changed; still leaves `hadoop.rpc.protection=integrity\|privacy` broken over Kerberos (no security-layer selection, outgoing requests never wrapped, no sealed wrap tokens); and its encryption zones cannot be required, pinned to a key, inspected through `FileInfo`, or pointed at a configured KMS. Rebased from v2.4.0 on 2026-12-13: the fork's own encryption-at-rest streams and its DIGEST-MD5 short-read fix were dropped for upstream's | Per kept patch in PATCHES.md: an upstream release with inotify, layer selection and wrapped requests, sealed wrap tokens, and the encryption-zone options and accessor, passing the fork's tests and the live Kerberos/KMS fixture. Drafts in [UPSTREAM-PROPOSALS.md](third_party/hdfs/UPSTREAM-PROPOSALS.md); not yet proposed upstream |

[PATCHES.md](third_party/hdfs/PATCHES.md) lists every changed file, how to
re-sync with upstream, and how CI holds the daemon to the fork's pinned
commit; [artio-drd/VENDORING.md](artio-drd/VENDORING.md) has the full account
of each defect.

## License

Copyright 2026 Xogta Technologies Limited

Licensed under the **Business Source License 1.1**, converting to Apache-2.0 four
years after each version's first public release. Production use is free for an organization that, with its
affiliates, has fewer than 50 employees and less than US$50 million in annual
revenue; any other production deployment needs a commercial licence from Xogta
Technologies Limited. Development, testing and evaluation are free for
everyone. See [LICENSE](LICENSE).

Third-party code and dependencies, and their licences, are listed in
[NOTICE](NOTICE) and [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md).
