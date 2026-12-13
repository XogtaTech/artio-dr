# HMS compatibility

Artio DR treats HMS compatibility as two independent gates:

1. **Core compatibility** means the Go stream recognizes the notification,
   preserves its server-provided message format and unknown fields, applies the
   configured location rewrite, and refuses to checkpoint a replayable event
   that the selected adapter cannot apply.
2. **Wire certification** means polling and replay passed against a real source
   and target HMS using the deployment's authentication mode.

Only a version that passes both gates is production-supported. The daemon does
not currently wire an HMS transport, so no Hive distribution is wire-certified
and readiness remains `HDFS_LIVE`.

## HMS backing databases

The metastore backing database is not part of Artio's compatibility contract.
Artio uses only the public HMS Thrift API and notification log; it never queries
or modifies the HMS relational schema. PostgreSQL, MySQL, MariaDB, Oracle, and
Microsoft SQL Server are therefore equivalent from Artio's point of view, and
the source and target HMS instances may use different database engines. Derby
is suitable for development fixtures but not for a production, concurrent, or
high-availability metastore.

The Hive distribution remains responsible for its JDBC driver, schema creation
and upgrade, transaction isolation, connection pooling, and database-specific
SQL. Artio acceptance must verify the HMS service rather than connect to its
database. In particular:

- `DbNotificationListener` is mandatory on the source HMS. For common Hive
  distributions it is configured through
  `hive.metastore.transactional.event.listeners`; the exact class name and
  property alias must follow the distribution's documentation. The target
  needs the listener only when it must emit its own downstream notifications;
- deployment acceptance must create and alter a disposable HMS object, verify
  that `get_current_notificationEventId` advances, and read those mutations
  back through `get_next_notification`. A configured class name alone is not
  sufficient evidence that the listener and backing notification tables work;
- the notification-log cleanup task must be enabled and its retention must
  exceed the maximum expected Artio outage;
- all HMS instances in an HA group must share a correctly upgraded schema;
- the target HMS must support the Thrift operations advertised by its Artio
  adapter; and
- database replication of the HMS schema must not run concurrently as a second
  metadata replication mechanism.

Artio's optional audit database is separate. Its PostgreSQL, MySQL/MariaDB,
Oracle, and SQL Server dialects do not imply direct access to the HMS database,
even when operators colocate both schemas on the same database server.

## Core object breadth

The normalized contract covers:

- databases: create, alter, drop;
- tables: create, alter, drop, including external tables and views represented
  by standard HMS `Table` objects;
- partitions: add, alter, drop;
- permanent functions: create and drop;
- catalogs and schema registry objects;
- primary, foreign, unique, not-null, default, and check constraints;
- table and partition column-statistics updates and deletes.

The exact Apache Hive 3.1.3 `EventMessage.EventType` matrix is locked by tests.
Later standard events are recognized separately so adapters can advertise them
without weakening compatibility with older servers. Unknown vendor events are
retained in the normalized envelope as `OTHER`.

The Go replayer applies database, table and partition create, alter and drop,
`ALTER_DATABASE` included. Every other in-scope event, standard or vendor, is
skipped rather than stopping the stream: the watermark advances past it, a
warning names the type (at most once per type every ten minutes), and
`artio_dr_metadata_events_unsupported_total{event_type}` counts it, with
vendor types labelled `OTHER`.

## Intentional exclusions

`INSERT` is informational because HDFS replication owns file convergence.
`OPEN_TXN`, `COMMIT_TXN`, `ABORT_TXN`, write-ID allocation, and ACID-write events
are classified but not replayed. Transactional/ACID table replication requires
a transaction-aware data plane and is not made safe by copying files plus HMS
DDL, so tables with `transactional=true` (including `insert_only`) are
detected from the table object in each event and withheld from both the
metadata and the file stream; see the README's "What it does not do". Authorization policies, Ranger/Sentry state, and temporary functions are
also separate control planes.

## Location portability

`PREFIX` mode rewrites a source NameNode prefix to a target prefix. `RELATIVE`
mode strips approved `hdfs://` authorities while preserving non-HDFS locations
such as `s3a://`, `abfss://`, and `gs://`. The body remains opaque; Artio does
not deserialize and reserialize a version-specific message merely to rewrite a
location, so vendor extension fields survive unchanged.

## Certification policy

Production certification targets currently vendor-supported CDP Private Cloud
Base and CDP Data Lake Runtime releases. Certification is recorded against the
exact CDP runtime/parcel and its shipped HMS API, not against an assumed generic
"Hive 3" version. Apache Hive remains the protocol and event-contract reference.
CDH, HDP, and standalone older Hive releases are migration compatibility only;
they do not receive production certification unless a supported customer estate
requires a dedicated qualification run.

| Platform family | Purpose | Status |
| --- | --- | --- |
| Supported CDP runtime | Production target | Core event matrix tested; wire certification pending |
| Apache Hive release sources | Protocol reference | Hive 3.1.3 event matrix locked by tests |
| CDH/HDP and older standalone Hive | Migration source only | Best-effort core compatibility |

Each CDP runtime must pass TLS where enabled and Kerberos SASL/GSSAPI,
notification gap recovery, every advertised adapter capability, location
rewriting, idempotent replay, and source/target object comparison. Production
wiring must reject an adapter/server combination whose capability set does not
cover a received replayable event.

### CDP notification acceptance

Do not assume a Cloudera Manager or Data Lake default from the upstream Hive
default. Inspect the effective HMS configuration generated for the exact CDP
runtime and then verify behavior. CDP estates may configure additional
transactional listeners such as `KuduMetastorePlugin`; Artio must never replace
the listener list with only `DbNotificationListener`.

Acceptance requires:

1. the effective transactional listener list contains
  `DbNotificationListener` and retains every CDP-managed listener;
2. a disposable database/table/partition sequence advances the current
  notification ID and is returned in order by `get_next_notification`;
3. cleanup retention exceeds the maximum recovery objective and a forced
  out-of-retention watermark is detected as a gap;
4. both active and passive HMS instances expose the same shared notification
  stream; and
5. the result records the exact CDP runtime, parcel, configuration revision,
  authentication mode, and backing database engine.