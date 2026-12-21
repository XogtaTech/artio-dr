# Two-cluster HDFS test harness

Runs a **primary** and a **DR** HDFS cluster side by side with the Artio DR
daemon replicating between them, and verifies replication end to end.

This harness is deliberately **not Kerberized** — it exercises the replication
data path (inotify → correlator → delay buffer → dispatcher → Spark →
`HdfsCopySink` → DR cluster). The Kerberos/KMS/HMS environment lives in
`../docker-compose.yml`.

## Layout

| Path | Purpose |
|---|---|
| `docker-compose.yml` | ZooKeeper, Postgres, primary NN+DN, DR NN+DN, daemon |
| `Dockerfile.hadoop` | Native-arch Hadoop 3.3.6 (builds on arm64 and amd64) |
| `Dockerfile.daemon` | Daemon + Spark 3.5.1 distribution on JDK 17 |
| `primary/`, `dr/` | Per-cluster `core-site.xml` / `hdfs-site.xml` |
| `artio-dr.yaml` | Daemon configuration |
| `artio-drd.yaml` | Go daemon configuration (HDFS sink) |
| `artio-drd-adls.yaml` | Go daemon replicating into an ADLS Gen2 container |
| `artio-drd-adls-worm.yaml` | The same, in WORM mode |
| `artio-drd-gcs.yaml` | Go daemon replicating into a GCS bucket |
| `adls-setup.sh`, `gcs-setup.sh` | Create the containers/buckets and seed watermarks |
| `seed-primary.sh` | Loads sample data and stages the FSImage TSV |
| `verify.sh` | End-to-end assertions |
| `volume-test.sh` | Create/modify/append/rename/delete churn cycles |
| `throughput-test.sh` | Real-volume throughput: bulk bytes and small-file rate |
| `repro-overwrite-loss.sh` | Minimal reproduction of the overwrite defect |
| `capture-screenshots.sh` | Renders the Grafana dashboard and Prometheus alerts |
| `observability/` | Prometheus scrape config and Grafana provisioning |

## Running it

```bash
# 1. Build the jars (JDK 17+ required; the project targets Java 17)
cd ../..
mvn -DskipTests package

# 2. Build the Hadoop base image
cd docker/test
docker build -f Dockerfile.hadoop -t artio-test-hadoop:3.3.6 .

# 3. Start both clusters
docker-compose up -d zookeeper postgres primary-nn primary-dn dr-nn dr-dn

# 4. Load sample data and stage the FSImage TSV the seeder reads
./seed-primary.sh

# 5. Start the daemon and wait for it to reach LIVE
docker-compose up -d artio-dr
docker logs -f artio-test-daemon        # look for "Live replication in progress"

# 6. Verify
./verify.sh
```

Tear down with `docker-compose down -v`.

## Ports

| Service | Host port |
|---|---|
| primary NameNode UI / RPC | 9870 / 8020 |
| DR NameNode UI / RPC | 9871 / 8021 |
| daemon admin (`/health`) | 8080 |
| daemon metrics (`/metrics`) | 9090 |
| ADLS daemon admin (`adls` profile) | 8083 |
| Azurite blob endpoint (`adls` profile) | 10000 |
| GCS daemon admin (`gcs` profile) | 8084 |
| fake-gcs-server (`gcs` profile) | 4443 |

## Replicating to ADLS Gen2

The `adls` profile adds Azurite — Microsoft's Storage emulator, which implements
the real Blob REST protocol including Shared Key signing — and a second
`artio-drd` that mirrors the same primary into an Azure container instead of the
DR HDFS cluster.

Azurite is here because two signing bugs got through every unit test written
from the specification and were caught on the first request to a real
implementation. See findings 18–20.

```bash
docker compose -f docker/test/docker-compose.yml --profile adls up -d
```

Then run the setup script, which does the two things the daemon deliberately
will not:

```bash
./docker/test/adls-setup.sh
```

**Creating the container.** The sink never creates one — a DR service principal
usually has no right to, so a missing container must be an error rather than a
silent provisioning step that hides a misconfigured target.

**Seeding the ZooKeeper watermark.** The daemon refuses to start on an
uninitialised watermark rather than silently replicating from transaction zero.
In production the Java tier seeds it after the bulk load; here it comes from the
primary's current `LastAppliedOrWrittenTxId`, so replication starts from now.

A daemon that started before the script ran will have halted on the
uninitialised watermark. That is the intended behaviour and it does not retry,
so the script restarts whatever is already up.

Then write to `/warehouse/**` on the primary and the objects appear under
`primary-prod/` in the container. `--profile adls-worm` runs the same sink in
WORM mode against a separate container and namespace: no overwrite, no delete,
every version kept at an `@g<txId>` suffix, and every operation — including the
deletes and renames that cannot touch an object — recorded in an
HMAC-chained, sealed journal under `_journal/`, keyed by a test-only value set
in the compose file. The daemon logs each journal key as it is written.

Credentials in these files are Azurite's published development account. Real
deployments authenticate with `authType: oauth` and a service principal, and
take the IDs from the environment (`AZURE_TENANT_ID`, `AZURE_CLIENT_ID`) and the
secrets from owner-only files (`AZURE_CLIENT_SECRET_FILE`,
`AZURE_STORAGE_KEY_FILE`, `AZURE_STORAGE_SAS_TOKEN_FILE`) rather than from
YAML. The plain secret variables are refused unless the daemon runs with
`-allow-env-secrets`.

## Replicating to Google Cloud Storage

The `gcs` profile adds fake-gcs-server and a third `artio-drd` writing to a GCS
bucket over the **native JSON API** — not the S3-compatible XML endpoint the Go
tier was previously limited to.

That distinction is the point of the profile. HMAC interoperability keys are a
compatibility shim that has to be minted per service account, and many
organisations disable interoperability at the project level, so a sink that can
only speak HMAC cannot be deployed there at all. The native client authenticates
the way the engine's GCS sink does: a service-account key, or the metadata
server under workload identity.

```bash
docker compose -f docker/test/docker-compose.yml --profile gcs up -d
./docker/test/gcs-setup.sh
```

The emulator is here for the resumable upload protocol, which is stateful — a
chunk sent at the wrong offset is still answered with a success status, so the
failure is silent corruption rather than an error.

**Existing HMAC configurations keep working untouched.** The credential decides
the API, mirroring Google's own application-default chain: an `accessKeyId`
means the S3 path exactly as before, a `serviceAccountKey` (or
`GOOGLE_APPLICATION_CREDENTIALS`) means the native API, and no credential at all
means workload identity. Setting `authType` explicitly overrides the chain.

`authType: none` appears in `artio-drd-gcs.yaml` and is emulator-only — real GCS
rejects every unauthenticated request. It exists because, unlike Azurite, there
is no emulator-friendly production auth mode to borrow.

## Directory renames and deletes

Worth knowing when reading the ADLS and GCS sections above: an object store has
no directories, and HDFS inotify does not say whether a renamed or deleted path
was one. A directory delete therefore removes every key under the prefix, and a
directory rename re-keys every object beneath it.

`artio-drd-adls.yaml` carries `atomicRename: false`. On a real
hierarchical-namespace account, setting it to `true` turns a renamed directory
into a single server-side metadata call instead of a full re-copy. Azurite has
no DFS endpoint, so the client detects that, logs it once, and falls back — which
is what the harness exercises.

## How the harness stands in for production

Three things differ from a production deployment. Each is a substitution for
infrastructure this single-host harness has no room for — the daemon code path
is unchanged in all three cases.

**Spark runs as `local[*]`.** The daemon JVM is the driver and also hosts the
executors, so copies execute in-process instead of on DataNodes.
`CopyPartitionExecutor` and `HdfsCopySink` run exactly as they would under
YARN; only placement differs. Production keeps `master: yarn`.

**The edit-log source is the primary's own name dir.** There is no standby
NameNode here, so `primary-nn-data` is mounted read-only into the daemon at
`/primary-nn-edits` and `standbyNameNodeEditsDir` points at it. This is the
same shape as the NFS-mounted or shared-edits location an operator exposes from
the standby — `StandbyNnEditLogSource` reads finalized `edits_NNNN-MMMM`
segments either way.

**`seed-primary.sh` rolls the edit log after checkpointing.** Seeding lands the
watermark at the fsimage's txId, and `EditLogReplayStrategy` then asks for
finalized segments *above* that watermark. A checkpoint finalizes everything up
to the txId and leaves the NameNode writing into a fresh in-progress segment,
which a finalized-segment manifest cannot see — so without a roll the manifest
comes back empty, the strategy reads that as retention exhaustion, and the chain
escalates to DistCp rescue (disabled here, so startup fails). See "Escalation on
an empty manifest" in the findings notes.

## Configuration notes

**`filter.excludeGlobs` excludes `*._COPYING_`.** `hdfs dfs -put` and DistCp
stage into `<name>._COPYING_` and rename on completion. Left in scope, the
daemon copies the transient path and then races the source's own cleanup —
observed as `FileNotFoundException` on every `-put`. Excluded, the completing
rename reads as a move *into* scope and the translator emits a `SUBTREE_SYNC`
of the final path, which is the intended handling. Any real deployment whose
writers use the FS shell or DistCp wants this exclusion.

**`delay.windowMs` is 300000 (5 minutes), matching production.** The window is
what makes batches meaningful: a path group accumulates five minutes of events
and flushes once, so a file written and then overwritten twice dispatches as one
ordered group rather than three separate batches. It is an ordering and batching
control only — nothing is dropped or filtered here — so a longer window trades
latency for batch quality, never completeness.

The cost is test runtime: each convergence phase now takes just over five
minutes rather than seconds. `verify.sh` takes `WAIT` (default 420s) and
`volume-test.sh` takes `CONVERGE_TIMEOUT` (default 600s); for a quick smoke run,
lower `delay.windowMs` in `artio-dr.yaml` and pass matching budgets.

**`delay.batchWindowMs` is 300000.** This is the batching period, and it is a
different control from `delay.windowMs`: the window delays each event
individually, so raising it alone does not group anything — at the previous 1s
default a 3000-file write dispatched as 154 batches of ~19. At 5 minutes the same
write travels as two batches. Worst-case lag is `windowMs + batchWindowMs`, so
10 minutes here.

**Audit belongs to the Java daemon.** The compose file runs `artio-drd`, which
has no audit writer and ignores the `audit:` block. The Java daemon reads it
(`DaemonConfig.getAuditConfig()`): with `enabled: true` it connects at startup
and validates the schema, so apply `artio-dr-deploy/schema/postgres/001-initial.sql`
to the compose Postgres (which creates the `artio_dr` database, not the schema)
before pointing the Java daemon at this file, or set `enabled: false`.

## Ordering guarantees the harness relies on

Two batches that touch the same DR path never run at once. Emission is not
single-threaded — the delay buffer emits on its dispatcher thread while the
catch-up coordinator emits straight into the dispatcher from the
leadership-transition thread, and the delay buffer is already running by then, so
live and catch-up batches overlap for the whole seed and replay. The dispatcher
therefore claims every routing key a batch touches before dispatching and holds
them until its metadata replay is done; a competing batch on any of those paths
waits. Batches on disjoint paths never wait on each other.

Within a batch, tasks for one path travel as a group ordered by txId and execute
sequentially, while distinct paths run in parallel. Both halves are needed:
per-path ordering alone would serialize unrelated work, and parallelism alone
would reorder writes to the same file.

## Metastore verification

`scripts/hms-flow-loop.sh N` creates N partitioned tables with one row per
partition through the primary metastore, and `scripts/hms-diff.sh` compares
the two metastore databases by SQL — databases, tables, partitions, columns,
partition keys, and locations. Locations are normalised past the cluster
prefix before diffing, because rewriting it is the point; the last check
asserts neither side names the other's NameNode.

The seeding goes through `artio-drd/integration/hmsflow`, which speaks the
metastore's Thrift protocol directly. Under amd64 emulation on Apple Silicon
the JVM clients are unusable here — the Hive CLI takes tens of minutes and
schematool core-dumps — so `seed-hms.sh` applies Hive's schema SQL with psql
rather than schematool, and DDL goes through the Go client.

`integration/zkseed` initialises the HMS watermark, which artio-drd otherwise
refuses to start against. In a real deployment the Java tier's bootstrap does
this; with no Java tier in the loop it has to be set explicitly.

## Screenshots

`capture-screenshots.sh` renders the shipped dashboard and the alert list to
PNG. `screenshots/` holds one pair per tier, because the two fill different
panels:

| file | tier | what it shows |
|---|---|---|
| `grafana-overview.png` | Java/Spark | every panel, including audit, catch-up, and configured delay against actual lag |
| `grafana-overview-go-tier.png` | Go | both planes live: phase, HA role, batch throughput, bytes per sink, batch duration, copy-task failures, metadata replay rate, both watermarks, metadata lag, poller liveness |

"DR replication lag" reads No data on the Go tier, and that is correct rather
than a gap. The Java tier defines it as the age of the oldest event still
waiting — the real RPO exposure — and the Go tier cannot compute it for the
data plane: HDFS edit batches carry transaction ids and no timestamps.

"Falling behind?" answers the same question with what each plane can state.
The metadata series is a true lag: metastore notifications carry the time the
primary recorded them, and it is measured from the oldest event still waiting,
so it returns to zero when level and does not drift on a quiet cluster. The
HDFS series is the SLOPE of Hadoop's getTxidsBehindEstimate rather than its
level, because the level counts edit-log transactions that never become events
and sits in the thousands on a fully caught-up cluster — Hadoop's own javadoc
says the value "is really only useful when compared to previous or subsequent
returned values".

The headline stat reads the pair together — "actual 3.68 mins / configured
5 mins" — so a glance answers whether the window is being honoured rather than
leaving a bare number to be compared against a config file.

"Configured delay vs actual" is the same pair over time on the Java tier:
actual lag climbs from zero and settles on the configured `delay.windowMs`,
because every event waits that window out before dispatch. Lag sitting on the
line is correct; lag *below* it means the measurement is wrong, and lag above
the worst case (`windowMs + batchWindowMs`) is the condition to act on. The
capture shows lag climbing, flattening exactly on the 5-minute line, dropping
as a matured batch dispatches, and climbing again — the buffer's sawtooth.

The configured metadata gate is drawn on the same panel, so measured lag can
be read against the policy that produced it. There is no delay window to draw:
the Java engine's `delay.windowMs` holds each event for a window before
dispatch and so puts a floor under its lag, and the Go daemon has no
counterpart — it applies as fast as it polls. Sub-second lag here is the
absence of that floor, not a broken measurement.

The Go-tier capture is taken with data and metadata replicating together —
tables and partitions created through the primary metastore while their files
land on HDFS — so the metadata panels carry real curves rather than flat
zeroes. `HEIGHT` on the capture script controls the viewport; the default is
tall enough for every panel, and a short one crops the last row silently.

The Go tier leaves the audit panels and catch-up invocations empty. Audit is a
JDBC writer it does not have and catch-up strategies run in the Spark engine,
so the series are absent rather than published as zero — a zero there would
read as healthy and idle instead of not-this-tier. `TestDashboardSeriesAreExposedOrExplained`
holds that list, so a new panel the Go tier cannot fill fails the build.

One thing to know when reading `prometheus-alerts-go-tier.png`: it was taken
with only the running tier scraped. `ArtioDrDaemonDown` matches
`up{job=~".*artio.*dr.*"}`, so scraping both tiers while running one — which
this compose file does deliberately, to prove both work — fires it for the
idle tier. A deployment scrapes only the tier it runs.

## What `verify.sh` checks

1. Daemon is `ACTIVE`, phase `LIVE`, healthy
2. Data present before startup replicated via FSImage seeding, byte-identical
3. A new write reaches DR, byte-identical
4. A delete propagates to DR
5. `/tmp/**` (excluded) does not replicate while `/warehouse/**` does
