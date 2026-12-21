# Artio DR — Operator Runbook

This runbook is intended to be read by an on-call SRE at 3 AM. It is
task-oriented: "alert fired → here is what you do." Background and
architecture live in the design documents; this file assumes you have
already read them, or can acquire the context from dashboards and logs
alone.

---

## 0. At a glance

**What does this service do?** Replicates an HDFS cluster plus its Hive
Metastore to one or more DR targets in near-real-time. Replaces Cloudera
BDR for clusters on Apache Hadoop.

**Where does it run?** As an active/passive pair of `artio-dr-daemon`
processes under `systemd`, on edge nodes of the primary cluster. Exactly
one daemon is ACTIVE at a time (enforced via ZooKeeper leader election);
the other(s) stand by to take over.

**How do I know it is working?**

| Signal              | Healthy              | Unhealthy                   |
|---------------------|----------------------|-----------------------------|
| `artio_dr_daemon_phase`       | `4` (LIVE)       | `1`, `2`, `3` for > 1 hour |
| `artio_dr_watermark_age_seconds` | < 300s         | > 1800s                     |
| `artio_dr_daemon_leader`      | exactly one `=1` | all zero, or multiple `=1` |
| `artio_dr_audit_db_healthy`   | `1`              | `0`                         |

The Grafana dashboard `artio-dr-overview` surfaces all four.

---

## 1. Incident response — by alert

### 1.1 `ArtioDrDaemonDown`

**What it means:** Prometheus cannot reach a daemon on a node. The
process is either dead, the node is down, or the metrics endpoint is
wedged.

**Immediate steps:**

1. Check if the standby took over:
   ```
   promql: sum(artio_dr_daemon_leader)
   ```
   If the result is `1`, DR is still running on another node. You have
   time to investigate the down node without pager pressure.

2. SSH to the reporting instance and inspect:
   ```
   systemctl status artio-dr-daemon
   journalctl -u artio-dr-daemon -n 500 --no-pager
   ```

3. Common causes: OOM (look for `Killed process` in `dmesg`), JVM
   crash (look for `hs_err_pid*.log` in the work directory), disk full
   on the edits-log staging mount.

4. Restart the daemon:
   ```
   systemctl restart artio-dr-daemon
   ```

**Resolution:** Daemon returns to `LIVE` phase; `daemon_leader` is `1`
on one node in the fleet.

---

### 1.2 `ArtioDrNoActiveLeader`

**What it means:** No daemon in the fleet is ACTIVE. Replication is
paused.

**Immediate steps:**

1. Check ZooKeeper quorum health:
   ```
   echo ruok | nc zk-01 2181   # expect 'imok'
   echo stat | nc zk-01 2181 | grep 'Mode'
   ```

2. Check that at least one daemon process is running:
   ```
   ansible artio_dr_nodes -a 'systemctl is-active artio-dr-daemon'
   ```

3. If no daemon is running: restart one and check logs for startup
   failures (config parse errors, catch-up strategy failing,
   edit-log source unreachable).

4. If daemons are running but no leader: leader election is stuck.
   Check ZK ACLs on `/artio/dr/leader` and the daemon logs for
   `LeaderElector` messages. In the worst case, delete that ZNode
   manually and let a daemon re-create it.

**Resolution:** `sum(artio_dr_daemon_leader) == 1`.

---

### 1.3 `ArtioDrWatermarkLagHigh` / `ArtioDrWatermarkLagCritical`

**What it means:** The daemon has not advanced its watermark in ≥ 30 min
(warning) or ≥ 2 hr (critical). Events are not being drained.

**Investigate in this order:**

1. Is the daemon actually the leader?
   ```
   artio_dr_daemon_leader{instance="..."} == 1
   ```
   If it says yes but lag is rising, the daemon is stuck, not idle.

2. Are batches dispatching at all?
   ```
   rate(artio_dr_batches_total[5m])
   ```
   If this is zero:
   - Inspect the delay buffer depth (`DelayBuffer` logs at DEBUG)
   - Check the event correlator — are HDFS events arriving but never
     pairing with HMS events? This stalls the correlator window.
   - Is the HDFS event source throwing? Look for
     `Catch-up required` in the daemon log.

3. Are batches failing?
   ```
   sum(rate(artio_dr_batches_total{status="FAILED"}[5m]))
   ```
   See 1.4 if so.

4. Is the SparkContext alive?
   ```
   artio_dr_spark_context_window_age_seconds
   ```
   If this value stopped incrementing, the context is dead.

**Common causes in order of likelihood:**
- DR NameNode unreachable (network partition, maintenance)
- Spark executors unable to write to a sink (object-store throttle,
  stale IAM credentials, Kerberos ticket expired)
- Primary-side HMS event rate exceeding the correlator capacity
  (rare but seen during bulk partition loads)

**Resolution:** `artio_dr_watermark_age_seconds < 300`.

---

### 1.4 `ArtioDrBatchFailureRateHigh`

**What it means:** > 5% of batches over the last 10 minutes ended in
`FAILED` or `PARTIAL` status.

**Investigate:**

1. Query the audit DB for failure samples:
   ```sql
   SELECT canonical_path, failure_sample, failed_count, tasks_count
     FROM artio_dr.batches
    WHERE status IN ('FAILED', 'PARTIAL')
      AND dispatched_at > now() - interval '30 minutes'
    ORDER BY dispatched_at DESC
    LIMIT 50;
   ```

2. The `failure_sample` column contains the first failure's message.
   Cluster by similarity and identify the dominant root cause.

3. Common patterns:
   - `AccessDenied` / `403` → IAM or Kerberos credential expired
   - `Connection refused` → sink NN/object-store down
   - `OutOfMemoryError` → single-file size exceeded executor heap
   - `FileNotFoundException` on source → file was deleted mid-copy;
     benign if the delete eventually replicates

**Do not** mass-requeue failed batches manually. The catch-up subsystem
will recover from watermark position on next leader restart if failures
are sustained.

**Resolution:** Failure rate back below 5%.

---

### 1.5 `ArtioDrAuditDbUnhealthy` / `ArtioDrAuditQueueBacklog` / `ArtioDrAuditDropsOccurring`

**What these mean:** Audit DB is unhealthy, the in-memory buffer is
backing up, or rows are being dropped (in order of escalation).

**Important:** DR replication itself is not affected — only forensic
audit. Do not page anyone overnight for audit-only alerts unless you
are also seeing data-plane issues.

**Investigate:**

1. Confirm the audit DB mode in the daemon's config. If it is
   `SHARED_WITH_HMS`, the HMS DB is the audit target; a hung HMS will
   look like an audit outage.

2. If the audit DB is a standalone Postgres/MySQL, check its own
   monitoring. Is it rejecting connections? Is disk full?

3. `ArtioDrAuditDropsOccurring` specifically means the `DROP_OLDEST`
   policy has kicked in. You are losing audit rows. Stop-gap: increase
   `audit.queue.maxSize` in the config and restart the daemon.

**Resolution:** `audit_db_healthy == 1`, `audit_queue_depth` falling.

---

### 1.6 `ArtioDrCatchupStuck`

**What it means:** Daemon is in `CATCHING_UP_EDIT_LOG` or
`CATCHING_UP_DISTCP` phase but not emitting events.

**Investigate:**

1. Look at the daemon log for the last `Strategy completed` or
   `Processing segment` line. That tells you what the coordinator was
   doing when it got stuck.

2. For `CATCHING_UP_EDIT_LOG`:
   - Is the standby NN edits dir readable? `ls -l` the path from the
     daemon host.
   - Are the segment file names parseable? Look for `edits_NNN-MMM`.
   - If JN_RPC mode: JN servlet may be rejecting with 403. See the
     design doc's note on `GetJournalEditServlet` ACLs.

3. For `CATCHING_UP_DISTCP`:
   - Grep the log for `[distcp]`. The YARN application URL is there.
   - Open the YARN UI; look at the DistCp application state.
   - If DistCp is stuck waiting on an unavailable queue, escalate
     queue capacity or resource allocation.

**Resolution:** Phase transitions to `LIVE` or at minimum events are
flowing (`rate(artio_dr_catchup_events_emitted_total[5m]) > 0`).

---

### 1.7 `ArtioDrDistCpRescueTriggered`

**What it means:** The edit log was too far behind to replay
incrementally; DistCp rescue ran (or is running).

**This is informational, not an emergency.** DR is recovering on its
own. Your job is to investigate the *root cause* so it doesn't happen
again.

**Post-incident:**

1. Look at the previous `watermark_age` trend. When did it start
   rising? Was there a daemon outage, a network event, a
   maintenance window?

2. Check HDFS edit log retention: `dfs.namenode.num.extra.edits.retained`
   in `hdfs-site.xml`. If retention is shorter than your outage
   tolerance, increase it.

3. File a follow-up ticket with the timeline for the next post-incident
   review.

---

## 2. Routine operations

### 2.1 Rolling restart of the daemon fleet

Artio DR is active/passive; restart the passive(s) first, then trigger
a failover.

```bash
# On each passive node:
systemctl restart artio-dr-daemon
# wait for it to report artio_dr_daemon_phase=4 (LIVE, but passive means
# it sits in STARTING until leadership is won — that's fine)

# Then trigger the active to step down:
curl -X POST http://active-node:8080/admin/resign

# Verify a passive picked up leadership:
# sum(artio_dr_daemon_leader) should still be 1

# Finally, restart the previously-active node:
systemctl restart artio-dr-daemon
```

Expected watermark lag during a rolling restart: a few seconds (only
the time the resigning daemon takes to flush in-flight batches and the
new leader takes to load watermarks and re-emit from last checkpoint).

### 2.2 Failover drill

Once per quarter, trigger a failover manually to confirm the passive
works.

```bash
curl -X POST http://active-node:8080/admin/resign
```

Validate:
- `sum(artio_dr_daemon_leader) == 1` within 30 seconds
- `watermark_age_seconds < 300` within 5 minutes
- `daemon_failover_events_total` on the newly-active incremented

### 2.3 Upgrading the daemon

```bash
# 1. Stop one passive
systemctl stop artio-dr-daemon

# 2. Install the new artifact
rpm -Uvh artio-dr-daemon-{new-version}.rpm

# 3. Start, wait for LIVE phase (it will be passive)
systemctl start artio-dr-daemon

# 4. Repeat for remaining passives

# 5. Fail the active over to an upgraded passive
curl -X POST http://active-node:8080/admin/resign

# 6. Upgrade the now-passive old active
systemctl stop artio-dr-daemon
rpm -Uvh artio-dr-daemon-{new-version}.rpm
systemctl start artio-dr-daemon
```

### 2.4 Adding a new sink

Sinks are declared in `artio-dr.yaml`. The daemon does NOT hot-reload
config — a restart is required. Sequence:

1. Add the sink block to the config on all nodes
2. If the new sink has a metadata target (e.g. HMS), ensure
   credentials/connectivity from ALL daemon nodes first
3. Rolling restart per 2.1

Copy tasks for historical partitions are NOT automatically backfilled
into the new sink. To bulk-seed: pause the primary workload, run
`hadoop distcp` to hydrate the new sink up to a known txId, then resume.
Live replication picks up from there. Alternatively, accept that the
new sink sees only forward-in-time data.

### 2.5 Key rotation for object-store sinks

Rotating IAM or ADLS SAS tokens:

1. Update Vault / secret store with the new credential
2. Restart each daemon (rolling, per 2.1) — credentials are read at
   SparkContext construction time, which happens per-window, but also
   at daemon startup. A rolling restart guarantees all daemons
   re-read.

### 2.6 Before serving a dataset from DR (Go daemon)

A caught-up stream is necessary, not sufficient. Ask the gate:

```bash
artio-drd readiness check \
  --readiness-url https://<dr-node-1>:8080/admin/readiness \
  --readiness-url https://<dr-node-2>:8080/admin/readiness \
  --token-file <admin-token-file> --ca-file <admin-ca.pem> \
  [--dataset <name>]
```

(On the daemon host itself, `http://127.0.0.1:8080/admin/readiness` needs
neither.) Exit `0` means the active daemon's stream is caught up and every
declared dataset (or each one named) is ready. A daemon with no dataset
declared is NOT READY; `--allow-empty` gates on the stream alone, for a
deployment that deliberately declares none. Exit `1` prints every blocker
with its action:

- `unsupported:<EVENT_TYPE>` — apply the skipped change to the DR metastore
  (or confirm the dataset does not need it), then
  `artio-drd readiness waive <config> --dataset <name> --condition unsupported:<EVENT_TYPE> --by <you> --reason <why> --expires <72h>`.
- `excluded` — the dataset has an ACID table or a filtered-out table, found
  by the stream, by the daemon's inventory of the primary metastore, or by
  the latest reconciliation (which lists every table it did not compare);
  bring it into scope, or waive with `--condition excluded`.
- `inventory` — the daemon could not list the dataset's tables on the
  primary metastore (`artio.dr.primary.hms` unset or unreachable), so it
  cannot rule out an excluded or ACID table. No waiver covers it; restore
  access to the primary metastore.
- `reconciliation` — `artio-drd readiness reconcile <config> --dataset <name>`;
  investigate any mismatch it lists.
- `authorization` — restore the dataset's Ranger policies with Ranger's export
  and import, then
  `artio-drd readiness attest <config> --dataset <name> --status restored --by <you> --note <what>`.

A waiver, attestation or reconciliation dated more than 5 minutes ahead of
the clock is refused as invalid where it is written and, if one is on
record, named in the blocker and never counted. Check the clocks, then
attest, reconcile or waive again.

A waiver is on record with who and why and stays visible in the report.
`--expires` is required and at most `2160h` (90 days). A waiver covers what
was on record when it was given — those skipped events, those excluded
tables, that reconciliation run, that attestation — so a new one blocks
again and needs its own decision. Revoke one with `artio-drd readiness unwaive <config> --id <id> --by <you> --reason <why>`.
Alert on `artio_dr_recovery_ready == 0` alongside lag.

---

## 3. Emergency procedures

### 3.1 DR cluster has been lost — restoring to a new cluster

Scenario: the DR HDFS cluster was destroyed (hardware failure, ransomware,
admin error). You need to rebuild DR to a fresh cluster.

1. Provision the new DR cluster. Get NameNode URIs + HMS Thrift URI.
2. Update `artio-dr.yaml` on all daemon nodes to point at the new DR.
3. **Clear the watermark** in ZooKeeper to force re-seeding:
   ```
   zookeeper-shell.sh zk-01:2181 delete /artio/dr/watermarks
   ```
4. Stage an FSImage for seeding:
   ```
   # On a primary-side edge node:
   hdfs dfsadmin -fetchImage /tmp/fsimage
   hdfs oiv -p Delimited -i /tmp/fsimage -o /tmp/fsimage.tsv
   hdfs dfs -put /tmp/fsimage.tsv hdfs:///artio-dr/seed-stage/
   ```
5. Start the daemon. It will enter `SEEDING` → `CATCHING_UP_EDIT_LOG`
   → `LIVE` automatically.

Runtime depends on namespace size. For a 100 TB / 50 M file
namespace, expect 4-12 hours for the seeding phase alone.

### 3.2 Daemon is corrupting DR — stop immediately

Scenario: you have evidence that the daemon is making DR worse (bad
replay, wrong sink, etc.).

```bash
# Stop EVERY daemon in the fleet:
ansible artio_dr_nodes -m systemd -a 'name=artio-dr-daemon state=stopped'

# Disable auto-restart:
ansible artio_dr_nodes -m systemd -a 'name=artio-dr-daemon enabled=no'
```

Do NOT delete the watermark. Leave it so that when the config is
fixed, the daemon resumes from the last known-good position.

### 3.3 Orphan batch cleanup

After a crash the state store may contain in-flight batch markers that
never got cleared. On startup the dispatcher runs a reconciliation
scan automatically — no action usually required. If reconciliation
keeps flagging the same batch (visible in daemon logs as
`orphan reconciliation`), manually remove the ZK entry:

```
zookeeper-shell.sh zk-01:2181 ls /artio/dr/inflight
zookeeper-shell.sh zk-01:2181 delete /artio/dr/inflight/<batch-id>
```

Then restart the active daemon. The missing batch is not lost — the
corresponding txIds are still below the watermark and catch-up will
re-emit on next startup only if the watermark itself was rolled back.

---

## 4. Escalation contacts

Replace these placeholders with your org's actual rotation:

- Primary on-call: `#oncall-data-platform` / PagerDuty service `data-dr`
- Subject matter expert: (team or individual)
- Vendor escalation: (not applicable — Artio DR is open source)

---

## 5. Version + changelog

This runbook is versioned alongside the daemon. Revisions ship in the
`artio-dr-deploy/docs/` directory of the corresponding release.

---
