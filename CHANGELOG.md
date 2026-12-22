# Changelog

Earlier releases are described on the GitHub releases page.

## v1.6.1

### Fixed
- `go install github.com/xogtatech/artio-dr/artio-drd/cmd/artio-drd@v1.6.1`
  works; artio-drd was checkout-only (iteration-17 low "avro replace blocks
  `go install @version`"). `artio-drd/go.mod` no longer replaces
  hamba/avro: it requires `github.com/xogtatech/avro/v2` v2.32.0, the
  XogtaTech fork with the GO-2026-5046/5047/5048 fixes under its own module
  path, and avroguard v0.2.1. The release tags `artio-drd/v1.6.1`.

## v1.6.0

### Security
- The metastore test fixture's held httpclient5 is 5.6.6 and httpcore5 /
  httpcore5-h2 5.4.4 (were 5.6.3 / 5.4.3; GHSA-72q8-9rgw-5g6j, async
  hostname verification). They are excluded from libthrift and never
  resolved; the pins exist so a scanner that ignores exclusions reads a
  fixed release.
- Paths from the primary are segment lists, checked and never cleaned
  (pentest 2026-12-21, E-3/E-4). Go daemon (`internal/safepath`) and Java
  engine (`SafePath`) refuse the same inputs: a `..`, `.` or empty segment, a
  separator, backslash or control character, any of those behind one
  percent-decode (`%2e%2e`, `%2e%2e%2f`), and double encoding (`%252e`).
  - HDFS sink: `targetPath` used `path.Join`, which cleaned
    `/warehouse/../../etc/passwd` to `/etc/passwd` and let a DELETE of `/`
    remove the target root. Both are refused before any target call; DELETE,
    COPY (overwrite), RENAME (either side) and SET_ATTRS apply only strictly
    beneath `targetRoot`, never to it. MKDIR and a subtree walk may name the
    root. The Spark copy engine's `TargetPathResolver` does the same
    (`resolve` is strictly beneath the base; `resolveAllowingRoot` for MKDIR
    and subtree walks); a refused path fails its task and, in WORM mode,
    leaves no journal entry.
  - Object-store sink keys: `sourcePrefix` is stripped only at a segment
    boundary; a qualified path must carry exactly the configured scheme and
    authority (`hdfs://nn:8020-evil/…`, `hdfs://user@nn:8020/…` and a
    foreign cluster are refused, no longer authority-stripped); a path
    outside the prefix's path, or the prefix itself, has no key, so a DELETE
    can no longer empty the whole mirror prefix.
  - Metastore location rewrite (HMS sinks in both engines, and the Java Glue
    sink, which used a literal `String.replace`): PREFIX matches only at a
    segment boundary (`warehouse-evil` is no longer rewritten to
    `mirror-evil`); RELATIVE strips only authorities listed exactly — no
    host-only match, and an empty `stripAuthorities` is refused (the Go
    daemon defaults it to `primary.namenode`'s authority). The path after an
    owned prefix or authority is checked; JSON escapes inside it (`\/`,
    unicode escapes) are refused, as the replayer would decode them after the
    check. An event with an unsafe owned location is not replayed and not
    retried: it is skipped as `unsafe-location`, logged, counted, and (Go)
    recorded for recovery readiness. `HmsBootstrapper` stops on one, naming
    it.
  - `targetRoot`, the object key `prefix`, `sourcePrefix` and the location
    prefixes are Artio's own settings: an unclean one stops startup.
- Proxies (pentest B-07): an always-direct destination written in a form the
  URL parser does not read as an address was proxied. `2852039166`,
  `0xa9fea9fe`, `0251.0376.0251.0376`, `169.254.43518` and
  `64:ff9b::a9fe:a9fe` are all 169.254.169.254 to a resolver that reads the
  host as inet_aton does; the JDK's own `InetAddress` reads the decimal and
  short forms that way too. The Go daemon's rule (`internal/proxyenv`) and the
  JVM's (`ProxyEnvironment`, which `HadoopProxy` and the default
  `ProxySelector` use) now read a host of one to four numeric parts as
  inet_aton does and an address in `64:ff9b::/96` as the IPv4 address it
  embeds, for always-direct only. `docs/proxy-conformance.json` follows
  artio-ingest's, now 153 cases, which both pass. A JVM given its own
  `-Dhttps.proxyHost` keeps the JDK's selector, whose `http.nonProxyHosts`
  patterns cannot list these forms.
- Iceberg location rewrite uses the same segment rule (pentest 2026-12-21,
  E-4, continued). `artio-drd iceberg` matched location prefixes with a
  plain prefix test and rewrote metadata JSON by text replacement: a
  metadata file, manifest list or manifest naming
  `…/metadata/../../../../etc/passwd` or `%2e%2e` was written to that key on
  the target and committed, a JSON-escaped location (`\/..\/`,
  `\u002e\u002e`) slipped past the match, and a source prefix matched
  inside another string (`copy-of=s3://src/…`). Now `Rewrites.Apply`,
  `RewriteJSON` and the manifest rewrite match only whole locations, at a
  segment boundary, with exact scheme and authority (`warehouse-evil` is no
  longer `mirror-evil`), longest prefix first; the path after the prefix is
  checked by `internal/safepath`; `RewriteJSON` decodes each string before
  matching and leaves unowned strings byte for byte; object keys on both
  sides are checked the same way. A table naming an unsafe owned location is
  skipped as `unsafe-location`: checked before any copy for the metadata
  file, nothing committed, logged, recorded under `refused` in the state
  file, and not retried until its metadata pointer moves. Rewrite prefixes
  (configured or answered by a placing catalog) are validated. The Java
  engine has no Iceberg rewrite of its own; tests in both engines now show
  `metadata_location`/`previous_metadata_location` in metastore events
  follow the metastore rule.
- Recovery readiness fails closed where it reported ready when DR could not
  serve a dataset (pentest 2026-12-21, E-5):
  - Globs are expanded. Each report lists every table of each dataset on the
    primary metastore (cached for a minute) and checks each against the
    replication filter exactly as a named table; a glob-only or
    whole-database dataset used to skip the check. A dataset whose tables
    cannot be listed (no `primary.hms`, or the listing failed) is blocked
    under the new `inventory` condition, which no waiver covers.
  - A Hive ACID table that existed before replication began is found by that
    inventory at the first check; it used to stay invisible until a
    reconciliation ran. `readiness waive --condition excluded` reads the same
    inventory, so its waiver covers those tables.
  - A waiver, attestation or reconciliation dated more than 5 minutes
    (`MaxClockSkew`) ahead of the clock is refused when written and, if on
    record, named in the blocker and never counted: a waiver dated +10 years
    waived today, and a future-dated attestation satisfied any maximum age.
  - Every declared dataset gates the verdict. The `critical` dataset key is
    removed (strict config refuses it, naming it), and with it the
    `critical` label on `artio_dr_dataset_ready`: a blocked "non-critical"
    dataset used to leave `/admin/readiness`, `artio_dr_recovery_ready` and
    `readiness check` READY. `readiness check --dataset` still gates on the
    datasets named.
- WORM journals are chained with HMAC-SHA256 under a vault-held key and end
  with a seal line naming the object and counting its entries; the old
  unkeyed SHA-256 chain could be recomputed by anyone who could write the
  journal, and an empty or cut-short journal read as clean. Go daemon: the key
  comes from `ARTIO_DR_JOURNAL_HMAC_KEY_FILE`; Java/Spark engine: from
  `hadoop.artio.dr.sink.wormJournalHmacKey` (a `vault:` placeholder). A WORM
  sink refuses to start without the key, with one shorter than 32 bytes, or
  with one equal to any of the sink's own storage credentials. New
  `artio-drd verify-journal`; `WormRestoreTool` now needs
  `--journal-key-file` and refuses any journal that is empty, unsealed,
  truncated, edited, reordered, renamed or sealed under another key, and a
  journal directory with none (it used to log a broken chain and restore
  anyway). Journals written before this change do not verify. README
  ("WORM journal integrity") and SECURITY.md say what the key gives: tamper
  evidence; on a plain filesystem the owner can rewrite a 0444 file, and S3
  Object Lock in compliance mode is the tamper-proof control.

### Fixed
- Watermark advances are a ZooKeeper compare-and-set in both engines. The
  Java `ZkStateStore.advanceHdfsTxId`/`advanceHmsEventId` and the Go
  `UpdateHDFSWatermark`/`UpdateHMSWatermark` read the record and wrote it
  back unconditionally, guarded only by a lock inside one process: two
  stores or clients (two daemons, each with its own session) advancing the
  two streams at once lost updates, and one stream's resume position went
  backwards (reproduced on main: HDFS 187 of 200, HMS 134 of 200; Go HMS
  205 of 207). Each advance now writes only at the version it read and, on
  BadVersion or NodeExists, re-reads after a short random backoff (at most
  100 attempts).
- `ZkStateStoreTest.concurrentAdvancesDoNotLoseUpdates` no longer asserts on
  threads it stopped waiting for: it joined each with a 30 s budget and then
  read the record, so on a slow or loaded host it failed with values that
  were still being written (about 73 s, both joins timed out). The tasks
  now start on one latch and every one is awaited to completion with its
  exception rethrown; a JUnit timeout is only a hang guard. A new test does
  the same with two stores on two sessions, and the Go live ZooKeeper test
  does it with two clients.

### Changed
- artio-drd requires thriftsasl v1.1.0 (a SASL `COMPLETE` before the
  exchange has finished is refused, D-01) and avroguard v0.2.0 (empty Avro
  blocks are counted and bounded, D-08); vendored.
- One proxy rule: both daemons now follow artio-ingest's `docs/PROXY.md`
  and pass its test vectors, `docs/proxy-conformance.json` (129 cases),
  copied here and diff-checked by `ci/check.sh` against artio-ingest's
  `main` (`ARTIO_INGEST_PROXY_VECTORS_REF` picks another ref; an unreachable
  upstream fails the check). Go (`internal/proxyenv`) and JVM
  (`ProxyEnvironment`) each test every case. What changed to get there:
  - `HTTPS_PROXY` and `https_proxy` (likewise `HTTP_PROXY`, `NO_PROXY`) set
    to different values stops startup; an empty upper-case value falls back
    to the lower-case one.
  - `NO_PROXY`: `.name` and `*.name` match names under it only, not the
    name itself (the JVM matched the bare name); a `:port` on a name or
    address is honoured (the JVM dropped it, widening the exemption); a
    name never matches an IP-literal destination; a malformed entry stops
    startup naming the variable and position (it was skipped).
  - Always direct now also covers `kubernetes.default`,
    `kubernetes.default.svc` and names under it, IPv4-mapped loopback and
    link-local addresses, and `KUBERNETES_SERVICE_HOST` compared as an
    address (`fd12::1` = `fd12:0::1`).
  - JVM: the rule is installed as the default `ProxySelector` (exact,
    ports and ranges included), unless `-Dhttps.proxyHost` or
    `-Dhttp.proxyHost` is given; `HTTP_PROXY` is honoured for http
    destinations (`http.proxyHost`/`http.proxyPort`, and carried to Spark
    executors); a `NO_PROXY` entry `http.nonProxyHosts` cannot say is
    warned. The s3a and gcs connector options take the proxy the rule picks
    for the store's endpoint.
  - The recorded proxy is `scheme://host:port` with credentials as
    `REDACTED` (both proxies as `https:<a> http:<b>` when they differ), in
    the readiness report, the verify health snapshot and the Java daemon's
    `event=proxy` line; it was the HTTPS proxy's `host:port` alone.
- The README says `ci/check.sh` builds offline (artio-drd's dependencies
  are vendored) and reads only the shared proxy vectors from GitHub.

## v1.5.1

### Changed
- The `artio-drd` container image is built on
  `gcr.io/distroless/static-debian13:nonroot` (Debian 13), pinned by its
  multi-arch index digest (`sha256:8ce6dd87…79b5`, amd64 and arm64), in place
  of the unpinned `static-debian12:nonroot`. The image still runs as
  65532:65532 (nonroot).

## v1.5.0

### Security
- Proxies: every HTTP client honours `HTTPS_PROXY`/`NO_PROXY`, with TLS end
  to end and verified against the destination. Go daemon: one Proxy function
  (`internal/proxyenv`) for every hand-built transport and
  `http.DefaultTransport`; the ECS/EKS container-credentials endpoint
  (`169.254.170.2`) and the GCE metadata server were sent to the proxy when
  one was set and `NO_PROXY` did not name them, and are now always direct,
  as are loopback, link-local and metadata addresses and the in-cluster
  Kubernetes API; a malformed proxy value stops startup naming the variable;
  a proxy in use is warned once, credentials redacted, and recorded as
  `proxy` in the readiness report and the verify health snapshot. Java
  daemon: Vault and the Hadoop HTTP clients read only the JVM's proxy
  properties, so `HTTPS_PROXY` alone gave direct connections; the variables
  are now mapped onto `https.proxyHost`, `https.proxyPort` and
  `http.nonProxyHosts` at startup (explicit `-D` wins, a disagreement is
  warned), logged once as `event=proxy`. The Spark copy carries them to the
  executors and sets the s3a and gcs connectors' proxy options from them
  where the sink does not.
- The Java daemon's Prometheus endpoint binds loopback by default; it used to
  bind 0.0.0.0 with no authentication. On any other address
  (`metrics.bindAddress` or `ARTIO_DR_METRICS_BIND`) the daemon refuses to
  start unless the endpoint serves TLS (`metrics.tls`: `keyStore`,
  `keyStorePasswordFile`, PKCS#12) and the scraper authenticates, with a
  bearer token from an owner-only file (`metrics.tokenFile` or
  `ARTIO_DR_METRICS_TOKEN_FILE`) or a client certificate
  (`metrics.tls.trustStore`). With a token set, every scrape needs it. The
  README has the matching Prometheus `scrape_configs`. The Go daemon serves
  `/metrics` on its admin listener, which already follows this rule.
- Recovery readiness fails closed. A daemon with no dataset declared is NOT
  READY ("no datasets declared"); `artio-drd readiness check --allow-empty`
  gates on the stream alone when that is deliberate. A table reconciliation
  does not compare — a Hive ACID table, one outside the filter, one dropped
  while it ran — now blocks the dataset as `excluded` until it is brought
  into scope or waived, so a pre-existing ACID table missing on DR no longer
  passes on a mismatch count of zero.
- Stored state is decoded strictly. A reconciliation record written before
  skipped tables were renamed to `skippedTables` used to lose its skipped
  list on read while `passed: true` survived, so a dataset with a Hive ACID
  table absent on DR reported READY until the next reconcile (indefinitely
  without `reconciliationMaxAge`). Now a stored reconciliation in any other
  shape — an unknown key, or a record filed under another dataset — is a
  failed run naming the decode error and "reconcile required"; no waiver
  covers it, `waive` refuses it, and reconciling the dataset replaces it
  without touching other datasets' records. The other readiness documents
  (skipped events, attestations, waivers) refuse unknown keys and trailing
  data, which makes the report an error and the gate NOT READY. Watermarks
  must carry all three fields and nothing else, in the Go daemon
  (`zkstate.DecodeWatermarks`) and the Java daemon (`ZkStateStore`), so a
  missing position is never read as zero. `readiness check` decodes the
  daemon's report strictly.
- Waivers must expire: `--expires` is required, at most 90 days, and a
  stored waiver without an expiry, or longer, does not apply. Every waiver
  is pinned to what it covers: reconciliation waivers to the reconciliation
  run (runs now carry an ID), authorization waivers to the attestation
  (attestations now carry an ID), as skipped-event and excluded-table
  waivers already were. `waive` refuses a condition that does not block.
- The admin API refuses to listen on an address other than loopback unless
  it is served over TLS and clients authenticate, with a bearer token from
  an owner-only file or a client certificate (mutual TLS). Go daemon:
  `admin.tokenFile` (or `ARTIO_DR_ADMIN_TOKEN_FILE`) and `admin.tls`
  (`certFile`, `keyFile`, `clientCaFile`); Java daemon: the same token and
  `admin.tls` (`keyStore`, `keyStorePasswordFile`, `trustStore`,
  `trustStorePasswordFile`, PKCS#12). With a token set, every endpoint
  requires it, reads included. `readiness check` and `verify` take
  `--token-file`, `--ca-file`, `--cert-file`/`--key-file` and refuse plain
  http off loopback. The Java daemon's inline `admin.token` is gone; the
  token comes from a file.
- DR's Hadoop KMS link must be https (`primary.kmsUrl`, each sink's
  `copy.kmsUrl`): plain http, which sent data encryption keys in clear, is
  refused at load and by the KMS client, and a redirect from https to http
  is refused. Plain http to a loopback address is accepted only for
  development with `ARTIO_ALLOW_LOOPBACK_HTTP=1` or `--allow-loopback-http`,
  with a warning. The Java daemon applies the same rule to `vault.addr` and
  follows no redirect.
- Configuration is decoded strictly. The Go daemon's YAML and `artio-drd
  iceberg` configs refuse unknown keys (yaml.v3 KnownFields) and a second
  document; the Java daemon refuses any key its loader did not read. The
  error names the key, so a misspelt `readiness:` or `requireEncryption:`
  can no longer leave the setting silently off.
- artio-drd moves to `github.com/xogtatech/avro/v2` v2.31.0-artio.2. The
  fork's own manifest now requires klauspost/compress 1.20.2 (artio-drd
  already resolved 1.20.2, so its build is unchanged there), and its date
  and time-millis encoders refuse values outside int32 instead of wrapping.
  The manifest writer does reach the fork's zstd encoder (`ocf.ZStandard`,
  for manifests the source wrote with zstd).
- The KMS client refuses a key version name of `.` or `..`, or one that
  contains `/`, before building the `/v1/keyversion/<name>/_eek` URL. Such a
  name was escaped, but `..` still collapsed the path.
- The HMS event transcoder refuses a struct field id outside the Thrift i16
  range instead of wrapping it onto another field's id.
- gitleaks: the Azurite development key is allowed by an exact-value,
  exact-path allowlist in `.gitleaks.toml` instead of per-line fingerprints
  in `.gitleaksignore`.
- artio-drd decodes Iceberg manifests with `github.com/xogtatech/avro/v2`
  (v2.31.0-artio.1 at first), a XogtaTech fork of `github.com/hamba/avro/v2` v2.31.0 with
  backported fixes for GO-2026-5046 (CPU exhaustion), GO-2026-5047 (integer
  overflow) and GO-2026-5048 (unbounded map allocation), selected by a
  `replace` in `artio-drd/go.mod` and vendored. Upstream hamba is archived
  with no fixed release. govulncheck no longer reports the three. avroguard
  still checks every block first. The fork is dropped when hamba publishes a
  fixed release. SECURITY.md and the manifest reader's comment describe the
  fork instead of "no fix".

### Added
- Per-dataset recovery readiness on the Go daemon. A caught-up stream no
  longer reads as "safe to promote": datasets declared under
  `artio.dr.readiness.datasets` are reported "not ready", with an actionable
  reason, while the DR site lacks something they need — a metastore event
  the stream skipped (by type, with its last occurrence), a table excluded as
  Hive ACID or by the filter, a failed, missing or stale reconciliation, or a
  missing operator attestation that authorization (Ranger) was restored.
  Waivers record who and why, expire, and never hide the blocker; a
  waiver of skipped events or excluded tables covers only what was on record
  when it was given. Skips are persisted in ZooKeeper before the HMS
  checkpoint passes them. Streaming is unchanged.
- `GET /admin/readiness` (200 ready, 503 not), the `artio-drd readiness`
  command (`check` gates promotion on the active daemon's report;
  `reconcile`, `attest`, `waive`, `unwaive` record), and the metrics
  `artio_dr_recovery_ready`, `artio_dr_dataset_ready`,
  `artio_dr_dataset_blockers` and `artio_dr_dataset_waived_blockers`.
- Reconciliation of a dataset on DR against the primary: tables, partition
  counts, file counts under HDFS locations and Iceberg current snapshot IDs,
  re-checked once after a settle delay. Run on demand, or by the active
  daemon every `readiness.reconcileIntervalMs`.
- `ci/jar-advisories.sh`: CI scans the daemon JAR with Trivy and fails on any
  advisory that has a fixed release.

### Changed
- Dependencies: thriftsasl v1.0.2 and avroguard v0.1.1 (both tagged, no
  behaviour change: the security-scanned code of the releases they follow).
- CI: the secure-cluster image build (`artio-drd/integration/secure-hadoop`,
  run by the `secure-cdp-floor` job) keeps Maven's local repository between
  runs. The Dockerfiles mount it as the BuildKit cache `artio-m2`;
  `run.sh` with `ARTIO_M2_DIR=<dir>` loads that directory into the cache
  before the build and saves it back after (`ci/m2-cache.sh`), and the job
  keeps the directory with actions/cache, keyed on the POMs. Every mvn in CI
  and in those builds retries Maven Central's 429 and 5xx answers five times,
  waiting as Retry-After asks.
- The compose demo's Go daemon config is `docker/artio-dr/conf/artio-drd.yaml`
  (was `artio-dr.yaml`), a Go config: the old file mixed Java engine
  sections into the file `artio-drd run` loads, so neither strict loader
  accepted it.
- The daemon JAR's Hadoop client is unshaded (`hadoop-common`,
  `hadoop-hdfs-client`, the MapReduce and YARN APIs) instead of
  `hadoop-client-api`/`-runtime`. The libraries Hadoop's shaded runtime
  bundled at Hadoop's own releases (Jackson 2.12, Jetty 9.4.57, Guava 33.4,
  jline 3.9, Kerby 2.0.3, Commons Configuration 2.10) now resolve under the
  parent POM: Jackson 2.21, Guava 33.8 (33.7.2 in hadoop-thirdparty 1.6.0),
  Kerby 2.1.2 and Commons Configuration 2.15. What only a Hadoop server or
  job runtime loads (Jetty server and HTTP, Jersey's servlet and JSON
  modules, the YARN client, jline, the reload4j binding) is no longer
  shipped. The 27 advisories in the v1.4.0 daemon JAR are gone; Trivy
  reports none.
- The Go daemon's images build with Go 1.26.12 (from 1.26.11), which fixes
  GO-2026-7049, GO-2026-7051 and GO-2026-7052 in `net/http`.
- Test dependency AssertJ 3.27.7 (from 3.24.2).
- The KMS key version name is escaped as one URL path segment when
  `artio-drd` decrypts an EDEK.
- Images declare a HEALTHCHECK (the daemon images probe the admin `/health`
  endpoint for liveness) and run as numeric non-root users (10001; the
  distroless image 65532). The compose test cluster sets `no-new-privileges`,
  and the CI ZooKeeper probe uses `zkServer.sh status` instead of netcat.
- Scanner findings that are not real are suppressed one at a time, each with
  its reason: inline for code, `.gitleaksignore` for the Azurite development
  key fixtures, and `osv-scanner.toml` / `.trivyignore.yaml` for the
  advisories in the secure-cluster test fixtures' POMs (the CDP-floor
  releases they emulate, and Jetty 9.4 with no fixed 9.4 release).

### Fixed
- The shipped example configs load under the strict loaders.
  `artio-dr-deploy/config/artio-dr.yaml.example` lacked the required `dr:` and
  `distcp:` sections and carried Go-only keys (`eventSource`,
  `primary.nameservice`); the compose demo's config is now a Go config (see
  Changed). Tests load every shipped `artio-dr*.yaml` with the Java loader and
  every `artio-drd*.yaml` with the Go loader, so they cannot drift again.
- `spark.partitionConcurrency`, documented in the deployment example, is
  read; it was ignored and the copy pool per partition was fixed at 4 (still
  the default).
- `artio-drd` no longer starts with a nil metastore replayer when the
  Kerberos replayer cannot be built: startup stops with the error instead of
  panicking on the first metadata event.
- `artio-drd` no longer panics on a Parquet footer whose binary length is near
  the integer limit; it reports the footer as truncated.
- An integer map key in a replayed metastore event that does not fit its
  Thrift type is an error instead of being silently truncated.

## v1.4.0

### Changed
- Supported platforms start at Cloudera Base on premises 7.3.1 SP3
  (7.3.1.500 or later), tested up to 7.3.5.0: Hadoop 3.1.1, Hive 3.1.3000,
  Iceberg 1.5.2, Spark 3.5.4, ZooKeeper 3.8.1. CDP 7.1.9 and 7.3.1 before SP3
  are not supported (Impala 4.0, Spark 3.4 or older); the path is an upgrade
  to 7.3.1 SP3. The README's "Supported platforms" section lists what each
  component is tested against.
- Java 17 only, and nothing Cloudera has deprecated or removed: no Java 8 or
  11, Spark 2, Python other than 3.11, RHEL 7.9 or PostgreSQL below 14. Every
  check runs its daemons, clients, executors, metastores and Hadoop servers
  on Java 17, Apache's Hive 3.1 and Hadoop 3.1 included (with the module
  flags Cloudera adds on Java 17).
- The copy engine (`artio-dr-spark`) compiles against Spark 3.5.4 and Scala
  2.12.18 (`provided`), the oldest Spark it supports, and against Java 17's
  class library; it no longer needs `scala-collection-compat`. The daemon
  also compiles against Spark 3.5.4.
- ZooKeeper's Logback no longer reaches the copy engine's Spark classpath,
  where it competed with Spark's own logging binding.

### Added
- `artio-dr-spark/integration/spark-compat/run.sh` (CI): the daemon, as a
  Java 17 client-mode driver, dispatches copy tasks to Apache's Spark 3.5.4
  and 3.5.8 standalone clusters with executors on Java 17, and checks every
  file arrives byte-identical.
- `artio-drd/integration/secure-hadoop/run.sh cdp-floor` (CI): Hadoop 3.1.4's
  NameNode, DataNode and KMS and a kerberized Hive 3.1.3 metastore, on Java
  17, at `privacy` RPC and data-transfer protection. The Go client and the
  daemon JAR's Hadoop and metastore clients both run against it. Its
  in-process Hadoop 3.1.4 client carries HADOOP-12760, the Java 9+ fix that
  Cloudera's Hadoop 3.1.1 has and Apache's 3.1.4 lacks:
  inotify, encryption-zone writes and reads, a copy between zones under
  different keys, and metastore reads and replay onto HDFS.
- The metastore compatibility run now writes an Iceberg 1.5.2 table through
  HiveCatalog on Hive 3.1.3, replicates its files and metastore events to a
  second site, and reads every row back there with Iceberg 1.5.2.
- ZooKeeper 3.8.1 in CI for both tiers: the Go state client (leader
  election, watermarks, digest ACLs, failover) and `zkseed`, and the Java
  state store and leader election (`-Dartio.zk.connect` points their tests
  at a real ensemble).

### Removed
- The prefix-string constructors of `HmsMetadataSink` and
  `ThriftHmsReplayer`, kept for callers of earlier releases; build them from
  a `LocationRewrite`.

## v1.3.0

### Changed
- The daemon's metastore client is Hive 4.1.0's standalone client
  (`hive-standalone-metastore-common`), from Hive 3.1.3's `hive-metastore`.
  It replicates from and to Hive 3.1 and Hive 4 metastores alike: every call
  DR makes goes through `HmsClient`, which issues only Thrift RPCs that both
  serve (Hive 4's client otherwise sends `create_table_req`,
  `get_database_req`, `drop_partition_req` and other calls a Hive 3.1
  metastore does not have). `HmsClientTest` holds each call to the RPC list of
  Hive 3.1.3's metastore.
- Hive 4 notification bodies are read: Hive 4's default `gzip(json-2.0)`
  format (Base64 gzip) is inflated as the event stream reads each event, so
  location rewriting, the ACID guard and both replayers see JSON from either
  release. `HiveNotificationMessagesTest` now also runs on bodies written by
  Hive 4.1.0's `JSONMessageEncoder` and `GzipJSONMessageEncoder`.
- `libthrift` 0.25.0 (from 0.13.0), clearing CVE-2020-13949,
  CVE-2026-43869, CVE-2026-43871 and CVE-2026-48586. `commons-lang` 2.6
  (CVE-2025-48924) is no longer a dependency or in the daemon JAR. The daemon
  still runs on Java 17; Hive 4.1.0 is the newest Hive release built for it.
- Metastore compatibility run (`artio-dr-core/integration/hms-compat/run.sh`,
  in CI): Apache's own `apache/hive:3.1.3` and `apache/hive:4.2.1` images,
  plain and Kerberos, and Glue (moto). Notifications from each release are
  replayed into every target, all eight event kinds, with an idempotent
  second pass and the drops; then the kerberized metastores' own logs are
  read back over SASL. No manifest of this repository depends on Hive 3.1.
- Kerberized HMS harness (`artio-drd/integration/secure-hadoop`): its test
  metastore is Hive 4.2.1 on Hadoop 3.4.3 and Java 21 (Derby 10.17,
  libthrift 0.25), and the MiniDFS/KMS fixture is Hadoop 3.4.3 with its
  libraries pinned to maintained releases.

### Fixed
- A purged range in the metastore notification log now stops HMS replication
  with the operator-facing gap error and bootstrap instructions, as designed.
  Hive's client threw on a gap before DR's own check could see it, so the
  stream retried the same poll indefinitely.

## v1.2.2

### Changed
- HMS and Glue replay read Hive 3.1 notification bodies with the daemon's own
  `HiveNotificationMessages` (Jackson 2 and Thrift's JSON protocol) instead
  of Hive's `JSONMessageDeserializer`. Jackson 1 (`jackson-mapper-asl`
  1.9.13, CVE-2019-10202 and CVE-2019-10172, no fixed release) is no longer
  a dependency or in the daemon JAR. `HiveNotificationMessagesTest` checks the
  reader against bodies written by Hive 3.1.3's `JSONMessageFactory`, and
  drives `ThriftHmsReplayer` and `GlueSdkReplayer` through all eight event
  kinds.
- `libthrift` 0.13.0 (from 0.9.3-1), clearing CVE-2018-11798 and
  CVE-2019-0205. It is the newest release Hive 3.1.3's metastore client runs
  on; it was run against a stock Hive 3.1.3 metastore, plain and
  Kerberos-authenticated.
- HMS integration harness (`artio-drd/integration/secure-hadoop/hms-server`):
  its test metastore's libraries are pinned to maintained releases (Jackson
  2.21, Netty 4.1.142, Jetty 9.4.58, Log4j 2.25, Guava 33.8, protobuf 3.25,
  Avro 1.11, ZooKeeper 3.8.6, snappy, commons, Kerby, and others), libthrift
  0.12.0, and log4j 1.2, Netty 3 and HiveServer2's Jetty runner are excluded.
  The harness passes as before.

## v1.2.1

Released with the Go module tag `artio-drd/v1.2.1`.

### Upgrade notes
- The daemon JAR no longer bundles the SQL Server JDBC driver. With
  `audit.mode: SHARED_WITH_HMS` on a SQL Server metastore database, put the
  driver on the classpath, as for every other database.

### Changed
- Java engine dependencies: Hadoop 3.4.3 (from 3.3.6), Spark 3.5.10
  (provided), Jackson 2.21.10, Logback 1.5.38, ZooKeeper client 3.8.8,
  Netty 4.1.142, Guava 33.8, with the libraries Hadoop and Hive bring in
  pinned in the parent POM. The daemon JAR no longer carries the
  metastore-server and SerDe jars `hive-metastore` declares (HBase
  2.0.0-alpha4 with Hadoop 2.7.1 and log4j 1.2.17, Tephra, Derby, the YARN
  ResourceManager, Jetty 9.3, ORC, Avro, Arrow), nor Netty 3 and
  protobuf 2.5; it is 126 MB instead of 197 MB. Both shaded JARs relocate
  Jackson, so a newer Jackson does not meet Spark's own. See "Java
  dependencies" in the README.
- `logback.xml` uses logback's `<condition>` element instead of a Janino
  expression, and Janino is no longer shipped. Logback 1.5 ignores the old
  `<if condition="...">` form here, which would have left the daemon writing
  no log at all; `LogbackConfigTest` now loads the shipped file and checks
  the root logger's appenders.

### Fixed
- The Java engine sent `audit.password: "${ARTIO_DR_DB_PASSWORD}"` (as in
  `docker/artio-dr/conf/artio-dr.yaml` and the deployment example) to the
  database as the literal text. A `${NAME}` in `audit.password` is now read
  through `SecretEnv`: from the file `NAME_FILE` names, from `NAME` only under
  `-allow-env-secrets` / `ARTIO_ALLOW_ENV_SECRETS=1`, and a placeholder that
  resolves to nothing stops startup with a message naming `NAME_FILE`. The
  systemd unit shows `ARTIO_DR_DB_PASSWORD_FILE` through `LoadCredential=`.
- A Kerberos metastore that refuses the SASL mechanism was reported as
  `SASL init token: write: broken pipe` when its close reset the connection
  under the client's token write. The client now reads the refusal already on
  the wire and reports the server's reason, as thriftsasl does.

## v1.2.0

### Upgrade notes
- **Breaking default: secrets come from files.** `artio-drd` (`run` and
  `iceberg`) and the Java daemon now refuse a secret supplied as a plain
  environment variable: `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`,
  `AWS_CONTAINER_AUTHORIZATION_TOKEN`, `AZURE_STORAGE_KEY`,
  `AZURE_STORAGE_SAS_TOKEN`, `AZURE_CLIENT_SECRET`, `ARTIO_DR_ADMIN_TOKEN`,
  and any `${NAME}` in an `artio-drd iceberg` config whose name holds a
  password, secret, token, credential or key (`POLARIS_CLIENT_SECRET`, ...).
  Move each to `NAME_FILE`, naming an owner-only file (mode 0400 or 0600).
  The startup error names the variable to move.
  One-line opt-out: `-allow-env-secrets` or `ARTIO_ALLOW_ENV_SECRETS=1`
  (each variable is then accepted and warned about once).
- `-require-secret-files` and `ARTIO_REQUIRE_SECRET_FILES`, the switches
  Artio Keyring and Artio Custody take, are accepted as aliases of the
  default; set together with the opt-in, they win. A value of either
  variable that is not a boolean is an error.
- Not covered: variables a library or child process reads for itself — the
  Java engine's Hadoop/S3A and JDBC clients, Spark, a cloud CLI, the Postgres
  image's `POSTGRES_PASSWORD` in the test compose files. Identifiers
  (`AWS_ACCESS_KEY_ID`, `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`) and
  `GOOGLE_APPLICATION_CREDENTIALS` (a path) stay plain variables.

### Added
- `artio-drd/internal/secretenv`: one helper for every secret the Go daemon
  reads from outside its config, and for `${NAME}` expansion in the `iceberg`
  config, where every `NAME` now also honours `NAME_FILE`.
- `SecretEnv` in the Java engine, the same rule for its admin token
  (`ARTIO_DR_ADMIN_TOKEN_FILE`).

### Changed
- `docker/docker-compose.yml` no longer sets `ARTIO_DR_DB_PASSWORD`, which
  nothing read. The deployment README no longer claims the daemon config
  expands `${env:VAR}`; it does not.
- Dependencies stay at their tags: the HDFS fork at
  `third_party/hdfs/v0.12.0-artio.1`, thriftsasl v1.0.1, avroguard v0.1.0.
