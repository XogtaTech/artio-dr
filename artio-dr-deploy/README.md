# Artio DR — Deployment Guide

This directory contains everything needed to deploy Artio DR into a
production environment: systemd units, example configuration, database
schema, Grafana dashboard, and Prometheus alerts.

For the runbook, see [`docs/RUNBOOK.md`](docs/RUNBOOK.md).

---

## Directory layout

```
artio-dr-deploy/
├── config/
│   └── artio-dr.yaml.example      # Annotated reference config
├── docs/
│   └── RUNBOOK.md                 # Operator runbook
├── grafana/
│   └── artio-dr-overview.json     # Importable Grafana dashboard
├── prometheus/
│   └── artio-dr-alerts.yml        # Alerting rules
├── schema/                        # Audit + state DDL, per RDBMS
│   ├── postgres/001-initial.sql
│   ├── mysql/001-initial.sql
│   ├── oracle/001-initial.sql
│   └── sqlserver/001-initial.sql
└── systemd/
    └── artio-dr-daemon.service    # systemd unit
```

---

## Prerequisites

On every daemon host:

- **JDK 17 or newer.** The daemon is built against JDK 17 and validated
  up to JDK 21.
- **Hadoop client configuration.** `core-site.xml`, `hdfs-site.xml`, and
  `hive-site.xml` readable at `/etc/hadoop/conf` (or whatever your
  deployment conventions dictate). The daemon uses Hadoop's
  `FileSystem` abstraction throughout, so any filesystem `core-site.xml`
  knows about is usable.
- **Kerberos client tools** if the cluster is Kerberized. A keytab for
  the daemon principal (service account) must be deployable to each
  host.
- **Network reachability** to:
  - Primary NameNode RPC port (usually 8020)
  - Primary HMS Thrift port (usually 9083)
  - Standby NameNode edits directory (NFS mount or HDFS path) *or*
    JournalNode RPC ports (usually 8485)
  - DR NameNode(s)
  - Audit database
  - ZooKeeper ensemble
  - Object stores if any S3/ADLS/GCS sinks are configured

On the DR targets:

- **Matching directory permissions** to whatever the primary uses.
  Artio DR preserves HDFS ownership by default when the sink is
  another HDFS cluster.
- **Matching HMS schema version** if HMS metadata replay is enabled.

---

## Quickstart

### 1. Install the RPM / deb / tarball

```bash
rpm -ivh artio-dr-daemon-*.rpm
```

This places:
- The JAR in `/opt/artio-dr/lib/`
- The startup script at `/opt/artio-dr/bin/artio-dr-daemon`
- The systemd unit at `/etc/systemd/system/artio-dr-daemon.service`

### 2. Configure

```bash
cp /opt/artio-dr/conf/artio-dr.yaml.example /etc/artio-dr/artio-dr.yaml
$EDITOR /etc/artio-dr/artio-dr.yaml
```

Every section under `artio.dr` in the example is required except `audit`,
`sinks`, `vault`, `kerberos` and `filter`, and a key the daemon does not know
is refused by name. Fields that must be set for any deployment:

- `zk.connect`, `zk.namespace`
- `primary.namenode`, `primary.hms`
- `dr.namenode`, `dr.hms`
- `audit.*` (see schema/ for the CREATE TABLE for your RDBMS)
- `sinks:` — at minimum one sink, even if it's a dry-run `NOOP`

The admin API and the Prometheus endpoint bind 127.0.0.1. To scrape from
another host, set `metrics.bindAddress`, `metrics.tls` and
`metrics.tokenFile` (or a `metrics.tls.trustStore` for mutual TLS); the
example's `metrics:` comment has the matching `prometheus.yml` job.

### 3. Create the audit schema

Schemas are version-numbered; always apply them in lexical order.

```bash
# Postgres example:
psql -h audit-db -U artio_dr -d artio_dr \
  -f /opt/artio-dr/schema/postgres/001-initial.sql

# MySQL:
mysql -h audit-db -u artio_dr -p artio_dr \
  < /opt/artio-dr/schema/mysql/001-initial.sql
```

All migrations are idempotent (`CREATE TABLE IF NOT EXISTS`); re-running
them is a safe no-op. Future schema revisions ship as `002-*.sql`,
`003-*.sql` etc. in the same directory.

### 4. Bootstrap ZooKeeper ACLs

```bash
zookeeper-shell.sh zk-01:2181 <<EOF
create /artio artio
create /artio/dr artio-dr
EOF
```

In production, set ACLs on these paths restricting write to the daemon
service account. The daemon will auto-create child znodes as needed.

### 5. Start

```bash
systemctl daemon-reload
systemctl enable artio-dr-daemon
systemctl start artio-dr-daemon
```

Watch the log:

```bash
journalctl -u artio-dr-daemon -f
```

You should see:
- `Artio DR daemon startup complete. Awaiting role assignment.`
- If this is the first daemon to start, then within a few seconds:
  `Role transition: ACTIVE`

### 6. Wire up observability

**Prometheus:**
```yaml
# /etc/prometheus/prometheus.yml
scrape_configs:
  - job_name: artio-dr
    scrape_interval: 30s
    static_configs:
      - targets:
          - artio-dr-node-01:9090
          - artio-dr-node-02:9090

rule_files:
  - /etc/prometheus/rules/artio-dr-alerts.yml
```

Copy `prometheus/artio-dr-alerts.yml` to
`/etc/prometheus/rules/` and reload Prometheus.

**Grafana:**
Dashboards → Import → upload `grafana/artio-dr-overview.json`. Select
your Prometheus datasource.

### 7. Verify

Five minutes after startup, the overview dashboard should show:

- Daemon phase: `LIVE` on one node, others unreachable (passive) or
  `LIVE` with `daemon_leader == 0`
- Watermark age: < 60 seconds and not rising
- Batch throughput: visible if there is any write activity on the
  primary
- Audit DB healthy: 1

Trigger a synthetic test: create a file on the primary, wait for it to
appear on DR:

```bash
# On the primary:
hdfs dfs -put /etc/motd /warehouse/artio-dr-test.txt

# 60-90 seconds later, on DR:
hdfs dfs -ls hdfs://dr-nn:8020/warehouse/artio-dr-test.txt
# Should exist with matching size
```

Clean up the test file (both sides) when done.

---

## High-availability deployment

Two or three daemon instances, all pointing at the same ZooKeeper
ensemble, same watermarks, same sinks. ZooKeeper leader election
ensures exactly one is ACTIVE at a time.

Recommended topology:

- Two daemons in the same DC as the primary cluster (same rack is fine)
- Optionally, one daemon in the DR DC for cross-DC failover scenarios

All daemons should be identically configured. The config file MUST be
byte-identical — the daemon does not fingerprint the config; diverging
configs across the fleet means behavior changes at every failover,
which is a diagnostic nightmare.

---

## Scaling considerations

Artio DR scales by SparkContext parallelism, not by daemon count. One
daemon is sufficient for clusters up to ~50 M files; two+ daemons are
for HA, not throughput.

To scale dispatch throughput:

- Increase `spark.executorInstances` in the config
- Increase `dispatch.partitionConcurrency` (thread count per Spark
  executor; default 8 works for HDFS sinks, tune up for high-latency
  object-store sinks)
- Bound the batch size via `delay.windowMs` — larger window = fewer,
  larger batches

For clusters above 100 M files, also:

- Increase `audit.queue.maxSize` (default 100K is comfortable to
  ~50 M files; larger namespaces generate higher event rates)
- Increase JVM heap via `ARTIO_DR_OPTS="-Xmx16g"` in
  `/etc/artio-dr/artio-dr.env`

---

## Security notes

- The daemon runs as an unprivileged service account. Do not run it
  as `hdfs` or `root`.
- Credentials (object-store access keys, audit DB password) should
  come from Vault/OpenBao (`vault:<path>#<field>` placeholders in
  `artio-dr.yaml`) — not plaintext in the file. The one `${NAME}`
  placeholder the daemon config expands is `audit.password`: written as
  `${ARTIO_DR_DB_PASSWORD}`, it is read from the owner-only file
  `ARTIO_DR_DB_PASSWORD_FILE` names (the unit below shows
  `LoadCredential=`), and the daemon refuses to start when that is not
  set rather than send the placeholder as the password. Other values are
  not expanded.
- The admin token comes from `ARTIO_DR_ADMIN_TOKEN_FILE`, an owner-only
  file (the unit below shows `LoadCredential=`). The plain
  `ARTIO_DR_ADMIN_TOKEN` variable is refused unless the daemon is started
  with `-allow-env-secrets` or `ARTIO_ALLOW_ENV_SECRETS=1`; see
  "Secrets" in the top-level README.
- The admin HTTP port exposes a `POST /admin/resign` endpoint. It binds
  loopback by default; to bind another address the daemon requires TLS
  (`admin.tls.keyStore`, a PKCS#12 store) and client authentication (the
  admin token, or mutual TLS with `admin.tls.trustStore`), and refuses to
  start otherwise. With a token set, every endpoint requires it.

---

## Uninstall

```bash
systemctl stop artio-dr-daemon
systemctl disable artio-dr-daemon
rpm -e artio-dr-daemon

# Optional: drop the audit schema (PERMANENT)
psql -h audit-db -U artio_dr -d artio_dr -c 'DROP SCHEMA artio_dr CASCADE;'

# Optional: clear ZooKeeper state (PERMANENT; destroys the watermark)
zookeeper-shell.sh zk-01:2181 rmr /artio
```

Uninstalling the daemon does not stop replication artifacts from
persisting on the DR — those remain. Cleaning them up is an HDFS /
object-store admin task, not something Artio DR does itself.

---
