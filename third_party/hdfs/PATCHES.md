# colinmarc/hdfs v2.12.0, forked

`github.com/colinmarc/hdfs/v2` at v2.12.0 with the local changes that
upstream does not have, under its own module path,
`github.com/xogtatech/artio-dr/third_party/hdfs`. The daemon imports that
path and `artio-drd/go.mod` requires it at a tagged version — not a
`replace`, which `go install` of a version does not honour. To change the
fork, push the change, tag it and re-pin: see `artio-drd/VENDORING.md`.

## Versions

The fork is tagged `third_party/hdfs/v0.12.0-artio.N` in this repository
(`v0.12.0-artio.1` is commit `5b320c2`, the v2.12.0 rebase with the MIT
`LICENSE`). The tag tracks upstream v2.12.0, but its major is 0, not 2:
Go requires a module at major version 2 or above to end its path in `/v2`,
and this module's path, `github.com/xogtatech/artio-dr/third_party/hdfs`,
does not. Rather than rename the path, the fork keeps upstream's minor and
patch (`0.12.0` for `2.12.0`) and counts its own builds in the prerelease
suffix (`-artio.N`), the scheme artio-ingest's iceberg-go fork uses.

The fork was rebased from v2.4.0 onto v2.12.0 on 2026-12-13: the tree is
upstream's v2.12.0, and only the patches upstream does not cover were
re-applied to it. Two of the v2.4.0 fork's patches are gone because upstream
now does the same thing (see *Dropped*).

## Base and licence

- **Upstream:** https://github.com/colinmarc/hdfs, tag `v2.12.0` (commit
  `31f5dae8ec83795f4d8e1c09b81bbf7d7e6d0755`, 2026-12-10). The project is
  now maintained at https://github.com/wgzhao/hdfs (colinmarc/hdfs redirects
  there); the tags and the module path `github.com/colinmarc/hdfs/v2` are
  unchanged.
- **Licence:** MIT. Upstream's `LICENSE.txt` (its copyright notice and
  permission notice) is kept unchanged in this directory, as MIT requires.
  `LICENSE` is an identical copy: when a module directory has no file named
  `LICENSE`, Go's module zip adds the repository root's, which here is the
  Business Source License of the rest of the repository and would sit beside
  the MIT text in every module download and `vendor/` tree. Keep the two
  files identical.
  Upstream's `README.md`, `CODE_OF_CONDUCT.md` and `.gitignore` are kept
  unchanged too.
- **Not copied:** upstream's `cmd/` (the `hdfs` command-line tool), `docs/`,
  `testdata/` (including `hadoopconf/testdata/`), `.github/`, its own
  `*_test.go` files, and its contributor files `AGENTS.md`, `CLAUDE.md`,
  `CONTRIBUTING.md` and `SECURITY.md` (this repository's `SECURITY.md`
  covers the fork).
- **Module path:** every import of `github.com/colinmarc/hdfs/v2` was
  rewritten to `github.com/xogtatech/artio-dr/third_party/hdfs`, including the
  `go_package` options in the `.proto` files, the generated `.pb.go` files and
  the `Makefile`'s proto mapping. Those are one- or two-line changes in about
  fifty files and are not listed below as patches. The package comment in
  `hdfs.go` and `README.md`, which name the upstream module, are left as
  upstream wrote them. The rewrite moves some imports out of gofmt's sort
  order; that is left alone so the diff against upstream stays the rewrite.
- **go.mod:** `go 1.26.0` (upstream says 1.26.9; the lower floor keeps
  `artio-drd`'s directive where it is); `golang.org/x/crypto` v0.61.0 and
  `golang.org/x/net` v0.65.0 (upstream has v0.60.0 and v0.63.0); the
  test-only and CLI requirements (testify, getopt, yaml) dropped with the
  tests and the CLI.

## Why it is here and not in vendor/

It used to live in `artio-drd/vendor/`. That worked until someone ran a
dependency upgrade: `go mod vendor` rebuilt the directory from pristine
upstream and deleted every local file in it, and the build then failed on
`InotifyEdits` and `FileEncryptionInfo` being undefined. `vendor/` is a cache
the toolchain owns and regenerates, so a fork kept only there is one
`go mod vendor` away from being lost.

The source of truth is now this directory, which is tracked. `go mod vendor`
regenerates `vendor/` *from* here (from the commit of it that
`artio-drd/go.mod` requires), so an upgrade can no longer erase the
fork — it can only fail to compile against it.

## Kept: what upstream v2.12.0 does not do

Line counts are against upstream v2.12.0 after the module-path rewrite.

| Patch | Files | Lines | Exit condition |
|---|---|---|---|
| **NameNode inotify** — `Client.GetEditsFromTxID`, `InotifyEdits`, typed event decoding. How the replicator learns what changed without polling. Upstream has the generated `inotify.pb.go` but no API over it. | `inotify.go` (new) | 198 | An upstream release exposes `getEditsFromTxid` and decodes its events. |
| **Kerberos security-layer selection** — answer the NameNode's RFC 4752 layer bitmask with the strongest layer both sides support, and engage the SASL transport for it. Upstream still echoes the server's payload (the `TODO` is still there); its QOP choice (unchanged since v2.4.0) is driven only by a TOKEN/DIGEST-MD5 challenge, which a Kerberos-only NameNode does not send. | `internal/rpc/kerberos.go` | +51 −4 | Upstream selects a layer from the GSSAPI token's bitmask. |
| **Wrapped outgoing NameNode requests** — `saslTransport.writeRequest`, signing for `auth-int` and sealing for `auth-conf`, with a per-connection sequence counter. Upstream's `saslTransport` still implements only `readResponse`, so it unwraps replies and sends requests in the clear. | `internal/rpc/sasl_transport.go` | +74 −10 | Upstream's `saslTransport` implements `writeRequest`. |
| **Sealed GSSAPI wrap tokens** (RFC 4121 §4.2.4), for `hadoop.rpc.protection=privacy`. gokrb5 v8.4.4 builds only unsealed tokens; upstream's privacy read decrypts the payload of an unsealed token, a shape no Java peer sends. | `internal/rpc/wrap_token_sealed.go` (new), `internal/rpc/sasl_transport.go` | 148 | gokrb5 or upstream builds and opens sealed wrap tokens. |
| **`ClientOptions.EDEKDecryptor`** — a caller-supplied EDEK decryptor used in place of upstream's built-in KMS client. Upstream finds the KMS only through the NameNode's key-provider URI and authenticates with the client's own Kerberos credentials and an SPN derived from the URL; the daemon names each cluster's KMS URL and SPN in its configuration (`kmsUrl`, `kmsSpn`) and talks to two clusters' KMSs. Without a decryptor, upstream's KMS client is used unchanged. | `client.go`, `kms.go` | +34, +56 | Upstream accepts a KMS URL/SPN override or a decryptor hook. |
| **`ClientOptions.RequireEncryption`** — fail `Create` and `Append` when the NameNode returns no encryption-zone metadata, so a missing DR zone cannot turn an encrypted copy into a plaintext one. | `client.go`, `kms.go`, `file_writer.go` | (in the above) +10 | Upstream offers a fail-closed option. |
| **`ClientOptions.ExpectedEncryptionKey`** — fail `Create` and `Append` unless the zone's key is the named one: `RequireEncryption` proves a zone exists, this proves it is the intended one (a key-disjoint DR copy). | `client.go`, `kms.go`, `file_writer.go` | (in the above) | Upstream offers an expected-key check. |
| **`FileInfo.EncryptionInfo()`** — the file's encryption metadata (`FileEncryptionInfo`, including `KeyName`) and whether it is in a zone, without reaching through `Sys()` into the internal proto package. `artio-drd`'s plaintext-copy refusal (`replication.HDFSSink.copy`) uses it; it replaced a reflection-based lookup. | `stat.go` | +15 | Upstream exports the file's encryption info. |

Tests for the kept patches: `inotify_test.go`, `inotify_decode_test.go`,
`encryption_test.go` (the decryptor hook on upstream's AES-CTR streams, fail-
closed paths, `FileInfo.EncryptionInfo`), `encryption_key_test.go`
(`RequireEncryption`, `ExpectedEncryptionKey`). The Kerberos patches have no
unit test of their own; they are exercised by the secure-hadoop fixture at
`ARTIO_QOP=integrity` and `privacy` (below), and upstream's own
`internal/rpc` tests pass against them.

Draft upstream proposals for each kept patch are in
[UPSTREAM-PROPOSALS.md](UPSTREAM-PROPOSALS.md). None has been posted.

## Dropped: covered by upstream

| v2.4.0 fork patch | Covered by | Evidence |
|---|---|---|
| **Encryption at rest** — AES-CTR read, create and append streams with offset-aware seek, KMS decrypt-EEK, the crypto-protocol version on `create`. | v2.9.0 (`Merge pull request #281 from urykhy/encryption`), hardened in v2.11.0 (AES-256 KMS keys, DEK expiry): `aes.go`, `kms.go`, the `enc` paths in `file_reader.go` and `file_writer.go`. | The fork's encryption tests, rewritten against upstream's `kmsGetKey`/`aesCreateCTRStream`/`FileReader.Seek`, pass; the secure-hadoop fixture's key-disjoint copy (read from a zone under one key, written to a zone under another, through MiniKMS) passes at all three protection levels. Only the decryptor hook and the two checks above were re-applied. |
| **DIGEST-MD5 short read** on protected block reads (`digest_md5_integrity.go`, `digest_md5_privacy.go`). | v2.7.0 (`b9b79fc fix(transfer): account for buffered bytes in SASL conn Read`): `Read` returns a leftover on its own before fetching a new frame; reworked again in v2.11.0 (`83ea9bc`). | `internal/transfer/digest_md5_stream_test.go`, kept here, fails against v2.4.0 (stall and corruption, integrity and privacy) and passes against v2.12.0 unmodified; the fixture's block reads pass at `integrity` and `privacy`. |

## Verification of this rebase (2026-12-13)

- `go test -race ./...` here: pass.
- Upstream v2.12.0's own unit tests, copied into a scratch copy of this tree:
  `internal/rpc`, `internal/sasl`, `internal/transfer`, `internal/security`
  and `hadoopconf` pass; the root package's failures (tests that need a
  running MiniDFS) are exactly the same set as on pristine v2.12.0.
- secure-hadoop fixture (`artio-drd/integration/secure-hadoop`, Kerberos
  MiniDFS plus MiniKMS, Hadoop 3.4.1), built from this tree:
  - `ARTIO_QOP=authentication`: `SECURE_HADOOP_ACCEPTANCE=PASS`.
  - `ARTIO_QOP=integrity` and `privacy`: every HDFS step passes (Kerberos
    NameNode RPC under the negotiated layer, encrypted read and write through
    the KMS, key-disjoint copy, expected-key refusal). The run first failed in
    the Kerberized Hive Metastore step (`hmsthrift: frame carries sequence
    N, expected 1`), which is not HDFS code and failed the same way on the
    pre-rebase commit (`404ebdd`): hmsthrift and thriftsasl counted the
    metastore's GSSAPI wrap tokens from 1, where a Java acceptor starts at a
    random value. With that fixed, `SECURE_HADOOP_ACCEPTANCE=PASS` at all
    three levels.

## Re-syncing with upstream

1. Download the new release (`git clone https://github.com/colinmarc/hdfs`
   and `git archive <tag>`, or `go mod download -json
   github.com/colinmarc/hdfs/v2@<tag>`) and copy its source here, without the
   files listed under *Not copied*, keeping `LICENSE.txt`, `LICENSE` and this file.
2. Rewrite `github.com/colinmarc/hdfs/v2` to this module path throughout
   (Go imports, `.proto` `go_package` options, `.pb.go` files, `Makefile`),
   but not in `README.md` or the package comment in `hdfs.go`.
3. For each row of *Kept*, check whether the release now does it (read the
   source; the exit condition says what to look for). Drop the ones it does,
   move them to *Dropped* with the release and the evidence, and re-apply the
   rest. `git log -- third_party/hdfs` and the pinned commit hold the current
   versions. Do not resolve a conflict by taking upstream's file whole: every
   kept row is a capability the replicator depends on.
4. `go test ./...` here, and upstream's own tests against the patched tree
   in a scratch copy. Then push, re-pin and re-vendor as below, and run the
   secure-hadoop fixture at each protection level
   (`ARTIO_QOP=authentication|integrity|privacy`).
5. If *Kept* becomes empty, delete this directory and require
   `github.com/colinmarc/hdfs/v2` directly.

## How CI checks the pin

`artio-drd/go.mod` requires this module at a pseudo-version naming the
commit that holds it, and `artio-drd/vendor/` holds a copy of that commit.
The `vendor` job in `.github/workflows/ci.yml` fails when `go mod vendor`
would produce anything other than the committed `vendor/`, and when
`third_party/hdfs` differs from the pinned commit (Markdown files excepted,
so this file can change without a re-pin). A change here therefore cannot
ship un-pinned:

    cd artio-drd
    go get github.com/xogtatech/artio-dr/third_party/hdfs@<pushed commit>
    go mod tidy
    go mod vendor
