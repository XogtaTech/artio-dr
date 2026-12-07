# Maintained HDFS extension

`artio-drd` uses a fork of `github.com/colinmarc/hdfs/v2` v2.4.0. Its source
is `../third_party/hdfs`, the module
`github.com/xogtatech/artio-dr/third_party/hdfs`, which `go.mod` requires at
the commit that holds it (no `replace`, so `go install` of the daemon by
version works). `vendor/` holds a copy of that commit. The extensions:

- `inotify.go` exposes `getEditsFromTxid` and typed event decoding over the
  existing NameNode connection.
- `client.go`, `file_writer.go` add `ClientOptions.ExpectedEncryptionKey` and
  `checkEncryptionKey`, failing create and append when the zone's key name is
  not the expected one. `RequireEncryption` proves a zone exists; this proves
  it is the intended one, which is what makes a key-disjoint DR target
  verifiable. Covered by `encryption_key_test.go`.
- `client.go`, `file_reader.go`, and `file_writer.go` add a KMS EDEK decryptor contract,
  encryption-zone protocol negotiation, fail-closed enforcement, and AES-CTR
  read/create/append streams with offset-aware seek handling.
- `internal/rpc/kerberos.go` and `internal/rpc/sasl_transport.go` make
  `hadoop.rpc.protection=integrity|privacy` work over a Kerberos-only
  connection. Upstream v2.4.0 has two defects here, and only the combination of
  both leaves `authentication` working while everything else fails:
  1. The handshake echoed the acceptor's token payload back verbatim, with a
     `TODO` acknowledging it. RFC 4752 §3.1 makes byte 0 of that payload a
     bitmask of the layers the server accepts, and the initiator must answer
     with exactly one. Echoing is a valid selection only when the server offers
     `auth` alone — so under `integrity` the client claimed integrity and then
     sent unwrapped RPC.
  2. `saslTransport` implemented `readResponse` but not `writeRequest`,
     inheriting the unwrapped one from `basicTransport`. A wrapped connection
     therefore unwrapped what it received and sent in the clear.

  The patch selects the strongest mutually supported layer, engages
  `saslTransport` for Kerberos-only connections (upstream engaged it only when
  the namenode also offered a delegation TOKEN auth), and wraps outgoing
  requests — signing for `auth-int`, encrypting for `auth-conf` — with a
  per-connection sequence counter, since gokrb5 stamps zero on every token and
  a peer with sequence detection rejects a repeated one.

- `internal/transfer/digest_md5_integrity.go` and
  `internal/transfer/digest_md5_privacy.go` fix a short read-count on both
  protected data-transfer conns. Each returned only the bytes taken from the
  frame it had just fetched, discarding those already copied out of the previous
  frame's remainder; the caller then believed fewer bytes had arrived and read
  again over them. It fires only when a frame leaves a remainder — which is what
  streaming a block read does and what the small control messages on the write
  path never do — so writes succeeded and reads returned
  `proto: cannot parse invalid wire-format data`.
  `internal/transfer/digest_md5_stream_test.go` is the specification: it stalls
  and corrupts against upstream, passes against the patch, and covers both
  integrity and privacy.

- `internal/rpc/wrap_token_sealed.go` (new) implements RFC 4121 §4.2.4 wrap
  tokens with confidentiality, for `hadoop.rpc.protection=privacy`. gokrb5
  builds only the unsealed layout — `header(16) || plaintext || checksum` — and
  never sets the Sealed flag, so there is nothing upstream to call. A sealed
  token appends the header to the plaintext, encrypts the whole thing, and
  rotates the result right by `RRC + EC`. Upstream's privacy *read* branch
  decrypted an unsealed token's payload, a shape no Java peer emits, so it
  cannot have been exercised against a real auth-conf cluster.

  Exercised by the secure-hadoop fixture at each level:
  `ARTIO_QOP=authentication|integrity|privacy`, with `ARTIO_DATA_QOP` to vary
  block-transfer protection independently.

The adjacent `inotify_test.go` and `encryption_test.go` are the executable
patch specification. Run:

```bash
(cd ../third_party/hdfs && go test ./...)
go test ./internal/hdfsclient
```

To change the fork: edit `../third_party/hdfs`, commit and push, then pin
`artio-drd` to that commit and re-vendor:

```bash
go get github.com/xogtatech/artio-dr/third_party/hdfs@<commit>
go mod vendor
```

`go mod vendor` is safe to run at any time: it copies the fork from the
pinned commit, never from upstream. CI fails when `third_party/hdfs` differs
from the commit `go.mod` requires, so a fork change cannot ship un-pinned. A
future upstream release may replace the fork only after the same tests and
the live Kerberos/KMS scenarios pass.