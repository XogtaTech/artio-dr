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
- **WORM journals** — the hash chain detects tampering but cannot prevent it;
  the journal prefix must sit under the same immutability policy as the data.
- **Encryption-zone posture** — key-disjoint DR requires `ezCheckPath` /
  `expectedEzKey` on HDFS sinks; without them a missing zone fails closed,
  but a *mis-keyed* one must too.

Out of scope: vulnerabilities in Apache Hadoop/Hive/Spark/ZooKeeper or cloud
provider SDKs themselves — report those upstream, and we will track the fix.

## Hardening checklist for deployments

- Kerberos on both clusters; distinct KMS keys per site (key-disjoint DR).
- `zk.digestAuth` set; ZK ensemble unreachable from client networks.
- Vault (or equivalent) for all sink credentials; nothing sensitive in YAML.
- WORM targets under Object Lock / immutability policy **including the
  journal prefix**.
- The daemon's admin port (8080) reachable only from operations networks —
  `/admin/watermark/hms` mutates replication state deliberately.
