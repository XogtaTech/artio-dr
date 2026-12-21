# artio-drd

The Go control-plane binary for Artio DR. The target architecture assigns the
years-long continuous replication process to this module and retains the
Java/Spark engine for bounded seed, catch-up, and rescue work.

Build the binary and start the continuous control plane with the same YAML used
by the Java daemon:

```bash
mkdir -p bin
go build -o bin/artio-drd ./cmd/artio-drd

bin/artio-drd run /etc/artio-dr/artio-dr.yaml
```

`run` validates configuration, connects to the shared ZooKeeper namespace,
participates in ephemeral-sequential active/passive election, serves `/health`
and `/admin/watermark`, and exits fail-closed if its ZooKeeper session expires.
The HDFS poller reads only while active, rejects an uninitialized seed handoff,
halts on retained-log gaps or handler failure, and checkpoints only after all
events through that transaction are handled. Its HDFS data path decodes native
inotify payloads, applies the Java-compatible path filter, translates namespace
operations, and fans out transactional copies to every configured HDFS sink.

`artio-drd verify` checks a running fleet:

```bash
bin/artio-drd verify \
  --health-url http://artio-dr-1.internal:8080/health \
  --health-url http://artio-dr-2.internal:8080/health
```

Assurance succeeds only when every configured instance returns a healthy
`/health` response and at least one instance reports the `ACTIVE` HA role:

- `0` — fleet healthy and an active leader exists
- `1` — assurance ran and detected an unhealthy fleet
- `2` — invalid invocation, context, or evidence write failure

Schedule it however you schedule one-shot jobs. Do not schedule a restart of
the daemon itself: systemd keeps it alive, and a scheduler owns only the
assurance run, its retries, identity, and alerting.

## Governance contract

Adding `--artio-orchestra-context` and `--evidence-out` together makes the run emit an
evidence bundle as well. Both are optional; the health check above needs
neither. The context is non-secret and supplied by the scheduler:

```json
{
  "tenant_id": "xogta",
  "project_id": "disaster-recovery",
  "correlation_id": "019-daily-assurance",
  "causation_id": "019-scheduler-dispatch",
  "trace_id": "trace-01",
  "environment_id": "onprem-prod",
  "identity_audit_handle": "sha256:identity-audit-record",
  "component_version": "0.1.0",
  "definition_version": "git:abc123",
  "retention_class": "audit-7y",
  "classification": "INTERNAL"
}
```

Unknown fields are rejected so tokens and endpoint credentials cannot be
silently copied into evidence. Health URLs must not contain credentials, query
parameters, or fragments.

The transport-neutral bundle contains one SHA-256-addressed health snapshot
artifact and one `VERIFY` evidence event. A trusted-side handoff registers
the `artifacts` and `evidence_events` arrays with the matching project APIs.
There are intentionally no dataset versions and no OpenLineage events: this is
service assurance and DR audit evidence, not data transformation lineage.

## Current migration boundary

`verify` is production-shaped and tested. The two missing HDFS client
capabilities are now implemented:

- `GetEditsFromTxID` runs through the existing HA, Kerberos/SASL NameNode
  connection. `hdfsclient.FetchAfter` resumes historical reads at the next
  txid and fails on retained-log gaps.
- HDFS creates advertise encryption-zone support. Encrypted files use the
  NameNode EDEK, an authenticated Hadoop KMS REST decryptor, and AES-CTR for
  create and append streams. The HDFS sink refuses, per file, to copy an
  encrypted source to a DR path outside any zone unless the sink sets
  `allowPlaintextCopy: true`; `requireEncryption: true`
  (`hdfs.ClientOptions.RequireEncryption`) additionally requires a zone for
  every file.

Protocol, resume, gap, KMS request, cipher, and append-offset tests pass. The
Docker acceptance fixture also runs the production Go client against Hadoop
3.4.3 MiniKDC, SPNEGO-secured MiniKMS, a Kerberized MiniDFSCluster and a
kerberized Hive 4.2.1 metastore. It
verifies historical and resumed inotify, a DR-keyed encryption-zone write,
the decrypted plaintext, different raw ciphertext, and `dr-key` encryption
metadata. The Java/Spark engine remains the bulk recovery implementation.

The HDFS continuous path is now wired for HDFS targets: typed event decoding,
Java-compatible filtering and rename-boundary behavior, recursive subtree sync,
rollback-safe copy, namespace operations, metadata stamping, fanout, Kerberos,
and separate source/target SPNEGO KMS decryptors. The Docker fixture proves Go
encrypted reads and writes against Hadoop 3.4.3.

Object-store sinks are wired across three clients behind one method set: S3 and
S3-compatible stores; ADLS Gen2 (different signing, blocks rather than parts, no
abort verb); and GCS over its native JSON API (single-segment object names,
CRC32C integrity, resumable uploads). GCS also still rides the S3 client when
configured with HMAC interoperability keys — the credential decides, mirroring
Google's application-default chain, so existing configurations keep working.

All three back a single `ObjectSink`, with compile-time assertions that each
satisfies the contract, so the OVERWRITE and WORM layouts are identical
whichever cloud a restore reads from.

Directory operations are prefix operations. HDFS inotify does not say whether a
renamed or deleted path was a file or a directory, and an object store has no
directories, so a directory delete removes every key beneath the prefix and a
directory rename re-keys every object under it — the stale keys found by listing
the store rather than inferred, so a file removed between the rename and its
replay does not survive at its old key.

ADLS Gen2 can do that rename server-side, over the DFS endpoint: on a
hierarchical-namespace account it is one metadata call over the whole subtree
rather than a re-copy. It is behind `atomicRename` and off by default, because
no emulator implements the DFS endpoint and the request shape has only been
exercised against a local double. A store that declines — a non-hierarchical
account, a credential the endpoint will not honour — latches the feature off and
falls back to copy-then-delete, which is correct everywhere. WORM keeps every
version at an `@g<txId>` suffix and records each operation, including the ones
that cannot touch an object, in a journal chained with HMAC-SHA256 under a
vault-held key (`ARTIO_DR_JOURNAL_HMAC_KEY_FILE`) and sealed with its entry
count; `artio-drd verify-journal` checks one (see the top-level README, "WORM
journal integrity").

The clients are hand-rolled rather than vendored, for the same reason the Thrift
and Prometheus surfaces are: an SDK pulls a large dependency tree into a binary
whose point is to be one static file. Each is exercised against a real
implementation of its protocol — MinIO, Azurite, fake-gcs-server — not only
against unit tests written from the same reading of the spec that produced the
client. That distinction has already paid for itself twice in the Azure signer.

An object-store sink reports `HDFS_LIVE` without an HMS metadata block, as any
data-only sink does.

The transport-neutral Go HMS stream core is implemented and tested separately.
It normalizes the Java event contract, rejects notification-log gaps, suppresses
replayed IDs, fences delivery and checkpointing on active ZooKeeper leadership,
and advances only the HMS half of the paired watermark. Production wiring still
requires generated Hive Metastore Thrift bindings, Kerberos SASL/GSSAPI, an
idempotent metadata replay sink with location rewriting, and MiniHMS acceptance.
The core now covers the complete Hive 3.1.3 event enum plus common later
catalog, constraint, and column-statistics events. Adapters must declare every
event they can apply; capability gaps and unknown vendor events halt before
checkpointing. See [HMS_COMPATIBILITY.md](HMS_COMPATIBILITY.md) for the object
and platform certification matrix.

The relational database behind HMS is opaque to Artio. Source and target HMS
instances may independently use PostgreSQL, MySQL/MariaDB, Oracle, or SQL
Server because all replication goes through Thrift; Derby is development-only.
`DbNotificationListener` is mandatory on the source HMS, and acceptance must
prove event-ID advancement plus notification reads rather than merely inspect
configuration. The optional Artio audit database is a separate concern.

Production HMS certification is CDP-first and tied to an exact supported CDP
runtime/parcel. Apache Hive sources define the protocol reference; CDH, HDP, and
older standalone Hive are migration-only compatibility targets. CDP-managed
transactional listeners, including Kudu plugins where present, must be preserved
when enabling or verifying `DbNotificationListener`.

The HDFS changes are a maintained fork of `github.com/colinmarc/hdfs/v2`
v2.12.0 in `../third_party/hdfs`, published as the module
`github.com/xogtatech/artio-dr/third_party/hdfs`. Read `VENDORING.md`
before changing that dependency.

## Test

```bash
go test ./...
(cd ../third_party/hdfs && go test ./...)
go vet ./...
./integration/secure-hadoop/run.sh
```