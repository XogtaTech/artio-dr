# colinmarc/hdfs v2.4.0, forked

`github.com/colinmarc/hdfs/v2` at v2.4.0 with local changes that upstream
does not have, under its own module path,
`github.com/xogtatech/artio-dr/third_party/hdfs`. The daemon imports that
path and `artio-drd/go.mod` requires it at the commit that holds it — not a
`replace`, which `go install` of a version does not honour. To change the
fork, push the change and re-pin: see `artio-drd/VENDORING.md`.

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

## Upgrading

Fetch the new upstream, re-apply the table above onto it, and replace this
directory wholesale. The tests listed under *What is added* are the ones
that fail first if a change is dropped, so run them before trusting the
result. Do not resolve a conflict by taking upstream's file whole: every
row above is a capability the replicator depends on.
