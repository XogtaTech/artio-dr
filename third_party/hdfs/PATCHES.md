# colinmarc/hdfs v2.4.0, forked

`github.com/colinmarc/hdfs/v2` at v2.4.0 with local changes that upstream
does not have, under its own module path,
`github.com/xogtatech/artio-dr/third_party/hdfs`. The daemon imports that
path and `artio-drd/go.mod` requires it at the commit that holds it — not a
`replace`, which `go install` of a version does not honour. To change the
fork, push the change and re-pin: see `artio-drd/VENDORING.md`.

## Base and licence

- **Upstream:** https://github.com/colinmarc/hdfs, tag `v2.4.0` (commit
  `13d9368869e6f7f0a8db9d92e52c2ab54dae483e`, 2023-07-16).
- **Licence:** MIT. Upstream's `LICENSE.txt` (its copyright notice and
  permission notice) is kept unchanged in this directory, as MIT requires.
  Upstream's `README.md` and `CODE_OF_CONDUCT.md` are kept unchanged too.
- **Not copied:** upstream's `cmd/` (the `hdfs` command-line tool), `docs/`,
  `testdata/`, `.github/` and its own `*_test.go` files.
- **Module path:** every import of `github.com/colinmarc/hdfs/v2` was
  rewritten to `github.com/xogtatech/artio-dr/third_party/hdfs`, including the
  `go_package` options in the `.proto` files, the generated `.pb.go` files and
  the `Makefile`'s proto mapping. Those are one- or two-line changes in about
  fifty files and are not listed below as patches.
- **go.mod:** Go 1.26; `google.golang.org/protobuf` v1.36.12 (GO-2024-2611),
  `golang.org/x/crypto` v0.61.0 and `golang.org/x/net` v0.65.0; the test-only
  requirements (testify, getopt) dropped with the tests and the CLI.

## Why it is here and not in vendor/

It used to live in `artio-drd/vendor/`. That worked until someone ran a
dependency upgrade: `go mod vendor` rebuilt the directory from pristine
upstream and deleted every local file in it, and the build then failed on
`InotifyEdits` and `FileEncryptionInfo` being undefined. The symptom looked
like an incompatibility with a newer `x/net`; it was not. `vendor/` is a
cache the toolchain owns and regenerates, so a fork kept only there is one
`go mod vendor` away from being lost.

The source of truth is now this directory, which is tracked. `go mod vendor`
regenerates `vendor/` *from* here (from the commit of it that
`artio-drd/go.mod` requires), so an upgrade can no longer erase the
fork — it can only fail to compile against it, which is a conversation
rather than a silent deletion.

## What is added

| File | Lines | Why |
|---|---|---|
| `inotify.go` | 198 | Edit-log streaming from the NameNode — `GetEditsFromTxID`, `InotifyEdits`. Upstream has no inotify support at all, and it is how the replicator learns what changed without polling the filesystem. |
| `internal/rpc/wrap_token_sealed.go` | 148 | Sealed GSSAPI wrap tokens, for a cluster negotiating auth-conf rather than auth-int. |

Plus their tests: `inotify_test.go`, `inotify_decode_test.go`,
`encryption_test.go`, `encryption_key_test.go`,
`internal/transfer/digest_md5_stream_test.go`.

## What is changed

Line counts are changed-or-added lines against upstream.

| File | Lines | Why |
|---|---|---|
| `file_writer.go` | 123 | Encryption-at-rest on write: an EDEK is fetched from the KMS and the stream is enciphered per HDFS transparent encryption. |
| `client.go` | 86 | Encryption zone awareness, and the entry points the additions above need. |
| `internal/rpc/sasl_transport.go` | 84 | Negotiating and carrying auth-conf, which pairs with the sealed wrap tokens. |
| `internal/rpc/kerberos.go` | 54 | The same negotiation on the NameNode connection. |
| `file_reader.go` | 30 | The read side of encryption-at-rest. |
| `internal/transfer/digest_md5_integrity.go` | 14 | DIGEST-MD5 framing fixes on the DataNode path. |
| `internal/transfer/digest_md5_privacy.go` | 14 | As above, for the privacy layer. |
| `internal/rpc/namenode.go` | 4 | Plumbing for the above. |
| `internal/transfer/sasl_dialer.go` | 6 | Module path only. |

## Why each change was made

The full reason for each row, including the two upstream defects that left
`hadoop.rpc.protection=integrity|privacy` broken over Kerberos and the
DIGEST-MD5 short read that corrupted protected block reads, is in
[`artio-drd/VENDORING.md`](../../artio-drd/VENDORING.md). In brief:

- **inotify** is how the replicator learns what changed on the source
  NameNode without polling the filesystem. Upstream has no inotify API.
- **Encryption at rest** (EDEK decryption through the KMS, AES-CTR read,
  create and append streams, fail-closed enforcement, and
  `ClientOptions.ExpectedEncryptionKey`) is what lets the DR copy land in an
  encryption zone under the DR site's own key, and prove the zone is the
  intended one. Upstream v2.4.0 had no transparent encryption.
- **SASL on the NameNode connection** (`kerberos.go`, `sasl_transport.go`):
  upstream echoed the server's security-layer byte instead of choosing one,
  and `saslTransport` never wrapped outgoing requests, so only
  `authentication` worked.
- **Sealed wrap tokens** (`wrap_token_sealed.go`): gokrb5 builds only unsealed
  RFC 4121 wrap tokens, so `privacy` needs its own.
- **DIGEST-MD5 short read** (`digest_md5_integrity.go`,
  `digest_md5_privacy.go`): upstream returned only the second half of a read
  that spanned a frame boundary, so protected block reads returned garbage.

## Offered upstream

No issue or pull request has been opened against colinmarc/hdfs for any of
these changes; none is recorded.

## Upstream status

Checked by reading upstream's source on 2026-12-13, not by running this
fork's tests against it. After two quiet years upstream released v2.5.0 to
v2.12.0 between 2026-11-30 and 2026-12-10. v2.12.0 adds transparent
encryption (a KMS client and AES-CTR streams), selects a QOP during the
Kerberos handshake, and reworks the DIGEST-MD5 read so a leftover is returned
on its own. It has no inotify API, no sealed wrap token, no
`ExpectedEncryptionKey`, and `saslTransport` still implements only
`readResponse`. Whether its encryption and DIGEST-MD5 code pass this fork's
tests has not been tried.

## Exit condition

The fork can go when an upstream release has an inotify API
(`GetEditsFromTxid`), wraps outgoing NameNode requests under
`integrity` and `privacy`, supports sealed wrap tokens (in this client or in
gokrb5), and lets a caller require a specific encryption-zone key, and when
the tests under *What is added* and the secure-hadoop fixture's live Kerberos
and KMS scenarios pass against it. Rebasing onto v2.12.0 would shrink the
fork to roughly inotify, the SASL wrapping and the sealed token, and is the
next step.

## Re-syncing with upstream

1. Download the new release (`go mod download -json
   github.com/colinmarc/hdfs/v2@<tag>` gives its directory) and copy its
   source here, without `cmd/`, `docs/`, `testdata/`, `.github/` or its
   tests, keeping `LICENSE.txt`.
2. Rewrite `github.com/colinmarc/hdfs/v2` to this module path throughout
   (Go imports, `.proto` `go_package` options, `.pb.go` files, `Makefile`).
3. Re-apply each row of the tables above that the release does not now do
   itself; `git log -- third_party/hdfs` and the pinned commit hold the
   current versions. Do not resolve a conflict by taking upstream's file
   whole: every row is a capability the replicator depends on.
4. `go test ./...` here: the tests under *What is added* are the ones that
   fail first if a change is dropped. Then push, re-pin and re-vendor as
   below, and run the secure-hadoop fixture at each protection level.

## How CI checks the pin

`artio-drd/go.mod` requires this module at a pseudo-version naming the
commit that holds it (`b7771bba92c7` as of this writing), and
`artio-drd/vendor/` holds a copy of that commit. The `vendor` job in
`.github/workflows/ci.yml` fails when `go mod vendor` would produce anything
other than the committed `vendor/`, and when `third_party/hdfs` differs from
the pinned commit (Markdown files excepted, so this file can change without a
re-pin). A change here therefore cannot ship un-pinned:

    cd artio-drd
    go get github.com/xogtatech/artio-dr/third_party/hdfs@<pushed commit>
    go mod vendor
