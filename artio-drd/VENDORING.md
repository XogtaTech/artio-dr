# Maintained HDFS extension

`artio-drd` uses a fork of `github.com/colinmarc/hdfs/v2` v2.12.0. Its source
is `../third_party/hdfs`, the module
`github.com/xogtatech/artio-dr/third_party/hdfs`, which `go.mod` requires at
a tag of this repository, `third_party/hdfs/v0.12.0-artio.N` (no `replace`,
so `go install` of the daemon from the module proxy can work). `vendor/` holds
a copy of that tagged commit.

`artio-drd` is a module of its own, `github.com/xogtatech/artio-dr/artio-drd`,
so `go install github.com/xogtatech/artio-dr/artio-drd/cmd/artio-drd@vX.Y.Z`
resolves only when the module tag `artio-drd/vX.Y.Z` exists; the repository's
`vX.Y.Z` tags name the root and do not. Without one, install by commit
(`...@<commit>`) or build from a checkout as the README shows.

The fork was rebased from v2.4.0 onto upstream's v2.12.0 on 2026-12-13.
Upstream now does transparent encryption (KMS decrypt-EEK, AES-CTR read,
create and append streams) and has fixed the DIGEST-MD5 short read, so the
fork uses upstream's code for both. `../third_party/hdfs/PATCHES.md` has the
patch-by-patch account of what was kept and dropped, with evidence, and
`../third_party/hdfs/UPSTREAM-PROPOSALS.md` has unposted drafts for
upstreaming what is left. What the daemon still needs from the fork:

- `inotify.go` exposes `getEditsFromTxid` and typed event decoding over the
  existing NameNode connection. Upstream has no inotify API.
- `ClientOptions.EDEKDecryptor`: the daemon's own KMS client
  (`internal/hdfsclient/kms.go`, configured by `kmsUrl` and `kmsSpn` per
  cluster) decrypts EDEKs in place of upstream's built-in KMS client, which
  can only find the KMS through the NameNode's key-provider URI. With no
  `kmsUrl` configured the decryptor is nil and upstream's client is used.
- `ClientOptions.RequireEncryption` and `ClientOptions.ExpectedEncryptionKey`
  fail create and append when the target is in no zone, or in a zone under
  another key. `RequireEncryption` proves a zone exists; the expected key
  proves it is the intended one, which is what makes a key-disjoint DR
  target verifiable. Covered by `encryption_key_test.go`.
- `FileInfo.EncryptionInfo()` reports a file's zone key. The plaintext-copy
  refusal (`internal/replication`, `encryptionZoneKey`) asks the source's
  and the target's `FileInfo` through it; it used to reach into `Sys()` by
  reflection because the proto type is internal to the client.
- `internal/rpc/kerberos.go` and `internal/rpc/sasl_transport.go` make
  `hadoop.rpc.protection=integrity|privacy` work over a Kerberos-only
  connection. Upstream (still in v2.12.0) has two defects here, and only the
  combination of both leaves `authentication` working while everything else
  fails:
  1. The handshake echoes the acceptor's token payload back verbatim, with a
     `TODO` acknowledging it. RFC 4752 §3.1 makes byte 0 of that payload a
     bitmask of the layers the server accepts, and the initiator must answer
     with exactly one. Echoing is a valid selection only when the server offers
     `auth` alone — so under `integrity` the client claimed integrity and then
     sent unwrapped RPC. Upstream's QOP choice runs only when the NameNode
     also offers a delegation TOKEN mechanism, and comes from that challenge.
  2. `saslTransport` implements `readResponse` but not `writeRequest`,
     inheriting the unwrapped one from `basicTransport`. A wrapped connection
     therefore unwraps what it receives and sends in the clear.

  The patch selects the strongest mutually supported layer from the Kerberos
  exchange, and wraps outgoing requests — signing for `auth-int`, encrypting
  for `auth-conf` — with a per-connection sequence counter, since gokrb5
  stamps zero on every token and a peer with sequence detection rejects a
  repeated one.

- `internal/rpc/wrap_token_sealed.go` (new) implements RFC 4121 §4.2.4 wrap
  tokens with confidentiality, for `hadoop.rpc.protection=privacy`. gokrb5
  builds only the unsealed layout — `header(16) || plaintext || checksum` — and
  never sets the Sealed flag, so there is nothing upstream to call. A sealed
  token appends the header to the plaintext, encrypts the whole thing, and
  rotates the result right by `RRC + EC`. Upstream's privacy *read* branch
  decrypts an unsealed token's payload, a shape no Java peer emits.

  Exercised by the secure-hadoop fixture at each level:
  `ARTIO_QOP=authentication|integrity|privacy`, with `ARTIO_DATA_QOP` to vary
  block-transfer protection independently.

Dropped in the rebase, because upstream covers them:

- The v2.4.0 fork's own AES-CTR streams, KMS plumbing and crypto-protocol
  negotiation on create: upstream v2.9.0 onward (`aes.go`, `kms.go`).
- The DIGEST-MD5 short read on protected block reads, where `Read` returned
  only the bytes of the newly fetched frame and dropped those already copied
  from the previous frame's remainder: fixed upstream in v2.7.0.
  `../third_party/hdfs/internal/transfer/digest_md5_stream_test.go` is kept
  as the specification; it fails against v2.4.0 and passes against v2.12.0.

The adjacent `inotify_test.go`, `encryption_test.go` and
`encryption_key_test.go` are the executable patch specification. Run:

```bash
(cd ../third_party/hdfs && go test ./...)
go test ./internal/hdfsclient ./internal/replication
```

To change the fork: edit `../third_party/hdfs`, commit and push, tag that
commit `third_party/hdfs/v0.12.0-artio.<n+1>` (an annotated tag; see
`../third_party/hdfs/PATCHES.md` for why the major is 0), then pin
`artio-drd` to it and re-vendor:

```bash
go get github.com/xogtatech/artio-dr/third_party/hdfs@v0.12.0-artio.<n+1>
go mod tidy
go mod vendor
```

`go mod vendor` is safe to run at any time: it copies the fork from the
pinned version, never from upstream. CI fails when `third_party/hdfs` differs
from the tagged commit `go.mod` requires, so a fork change cannot ship un-pinned. A
future upstream release may replace the fork, or a part of it, only after the
same tests and the live Kerberos/KMS scenarios pass; `PATCHES.md` gives the
exit condition for each kept patch.
