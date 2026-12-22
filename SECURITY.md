# Security Policy

## Supported versions

| Version | Status |
|---|---|
| `main` | Active development — security fixes land here first |
| Tagged releases | Supported for 6 months after the next release |

Artio DR is pre-1.0; only the current `main` is supported. If you run
anything else in production, you are the support channel.

## Reporting a vulnerability

**Email: security@xogtatech.com** (monitored; PGP available on request).

Please do **not** open a public GitHub issue for anything exploitable.

Include what you can of: affected component (`artio-drd` Go daemon vs the
Java engine), deployment shape (kerberized? KMS? which sinks?), and a
reproduction or PoC. We aim to acknowledge within **3 business days** and to
publish a fix or mitigation within **90 days**, sooner for actively
exploitable issues. Coordinated disclosure is expected in return; we will
credit reporters unless asked otherwise.

There is no bug bounty.

## Scope notes

Artio DR moves data between clusters and cloud stores and holds the
credentials to do so. Areas of particular sensitivity:

- **Credential handling** — Vault resolution, keytab login, cloud sink
  secrets must never be logged or persisted outside their stores.
- **The ZooKeeper watermark seam** — anyone who can write the watermark node
  can redirect or rewind replication. Secured deployments should enable
  `zk.digestAuth` (digest ACLs); world-open ZK ACLs are a known limitation of
  unsecured mode.
- **WORM journals** — the HMAC-SHA256 chain and seal, keyed by a vault-held
  secret separate from the storage credentials, make tampering evident to
  whoever holds the key; they cannot prevent it. On a plain filesystem a
  read-only (0444) journal is still rewritable by its owner. The journal
  prefix must sit under the same immutability policy as the data — S3 Object
  Lock in compliance mode is the tamper-proof control.
- **Encryption-zone posture** — key-disjoint DR requires `ezCheckPath` /
  `expectedEzKey` on HDFS sinks; without them a missing zone fails closed,
  but a *mis-keyed* one must too.

Out of scope: vulnerabilities in Apache Hadoop/Hive/Spark/ZooKeeper or cloud
provider SDKs themselves — report those upstream, and we will track the fix.

## Avro decoding

`artio-drd` decodes Avro with `github.com/xogtatech/avro/v2` v2.32.0, the
XogtaTech fork of `github.com/hamba/avro/v2` under its own module path,
required in `artio-drd/go.mod` (no `replace`) and vendored. The fork carries fixes for the three advisories against hamba
v2.31.0: GO-2026-5046 (CPU exhaustion when an array or map block count is
huge), GO-2026-5047 (integer overflow: MinInt64 counts, overflowing
cumulative counts, negative block sizes) and GO-2026-5048 (unbounded map
allocation). `govulncheck ./...` in `artio-drd` reports none of them.

The daemon decodes Avro in one place: `internal/iceberg.ReadAvro`, for the
Iceberg manifests and manifest lists it reads from a source store. It does not
hand the library raw bytes. [`github.com/xogtatech/avroguard`](https://github.com/xogtatech/avroguard),
our shared pre-validator (its README says which check answers which
advisory), parses the container header and every block itself, refusing a file over 128 MiB stored or
decompressed, a block over 64 MiB, more than 4,194,304 records in a block, a
value over 16 MiB, more than 4,194,304 items in one array or map (summed
across its blocks), nesting deeper than 128 levels and schema text nested
deeper than 512 (Iceberg writers target 8 MiB manifests). It then walks every
datum against the schema, so each count the library will loop over has been
checked (MinInt64 refused, sums bounded, items present in the block's bytes,
zero-width items capped at 1,048,576 per block) before the library decodes it
under a dedicated `avro.Config` behind a `recover`. The limits are
`iceberg.ManifestLimits`. Crafted inputs for each advisory are in the
library's own tests and fuzzer, and `internal/iceberg/manifest_bounds_test.go`
checks them against the manifest limits.

## Hardening checklist for deployments

- Kerberos on both clusters; distinct KMS keys per site (key-disjoint DR).
- `zk.digestAuth` set; ZK ensemble unreachable from client networks.
- Vault (or equivalent) for all sink credentials; nothing sensitive in YAML.
- WORM targets under Object Lock / immutability policy **including the
  journal prefix**.
- The daemon's admin port (8080) reachable only from operations networks —
  `/admin/watermark/hms` mutates replication state deliberately.
