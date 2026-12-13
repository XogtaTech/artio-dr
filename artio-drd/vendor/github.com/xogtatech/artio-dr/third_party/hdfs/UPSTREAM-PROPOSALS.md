# Upstream proposals (drafts, not posted)

Drafts of what each patch still kept in this fork would look like as an
issue or pull request against https://github.com/wgzhao/hdfs (formerly
colinmarc/hdfs), against v2.12.0. **None of these has been posted.** No issue
or pull request has been opened upstream; when one is, record its URL here
and in `PATCHES.md`.

Each section is self-contained so it can be filed on its own. The code is in
this directory; the line references are to this fork at the commit that
`artio-drd/go.mod` pins.

---

## 1. Kerberos: select a SASL security layer, and wrap outgoing requests

**Problem.** Against a NameNode with `hadoop.rpc.protection=integrity` or
`privacy` and Kerberos-only authentication, the client cannot make an RPC.
Two defects combine:

1. In `doKerberosHandshake` (`internal/rpc/kerberos.go`) the client signs
   the acceptor's final token payload and sends it back unchanged (the
   `TODO: Make sure we can support what is required` is still there). RFC
   4752 §3.1 makes byte 0 of that payload a bitmask of the layers the server
   offers, and the client must answer with exactly one. Echoing the mask is a
   valid answer only when the server offers `auth` alone, which is why
   `authentication` works. The existing QOP choice only runs when the
   NameNode also offers a TOKEN mechanism, and takes it from the DIGEST-MD5
   challenge, not from the Kerberos exchange.
2. `saslTransport` (`internal/rpc/sasl_transport.go`) implements
   `readResponse` but not `writeRequest`, so it inherits `basicTransport`'s:
   after negotiating a layer, the client unwraps replies but sends requests
   in the clear, and the NameNode drops the connection.

**Proposed change (no public API).**

- In `doKerberosHandshake`, read the offered mask from `nnToken.Payload[0]`,
  choose the strongest of `0x04` (conf), `0x02` (integrity), `0x01` (none)
  that is offered, answer with that byte followed by the server's three-byte
  max-buffer value, and set `c.transport` to match (a `saslTransport` with
  `privacy` for conf, without for integrity, `basicTransport` for none).
  Fail if no supported bit is set.
- Add `saslTransport.writeRequest`: build the ordinary request packet, wrap
  it in a GSSAPI wrap token (initiator seal usage), and send it as an
  `RpcSaslProto{State: WRAP, Token: ...}` addressed to call id -33 — the
  mirror image of `readResponse`. Keep a per-connection send sequence number
  and stamp it on each token (recomputing the checksum), because gokrb5's
  `NewInitiatorWrapToken` always uses zero and a peer with sequence
  detection rejects repeats.

**Patch summary.** `kerberos.go` +51 −4, `sasl_transport.go` +74 −10.
Verified against a Kerberized MiniDFS (Hadoop 3.4.1) at all three protection
levels. A unit test can drive `doKerberosHandshake` against a scripted
NameNode that offers each mask and asserts the reply byte and the wrapped
first request.

---

## 2. Sealed GSSAPI wrap tokens for `privacy`

**Problem.** Under `hadoop.rpc.protection=privacy` the Java NameNode sends and
expects RFC 4121 §4.2.4 wrap tokens with the Sealed flag: the 16-byte header
is appended to the plaintext, the whole is encrypted, and the result is
rotated right by RRC + EC. gokrb5 v8.4.4 builds and verifies only unsealed
tokens. The client's privacy read path decrypts the payload of an
*unsealed* token (`crypto.DecryptMessage(wrapToken.Payload, ...)`), which is
not a shape a Java peer produces, so privacy cannot have worked against a
real cluster.

**Proposed change (no public API).** Add `sealWrapToken(key, seq, payload)`
and `openWrapToken(key, token)` in `internal/rpc` implementing §4.2.4 (EC
filler, RRC rotation, acceptor/initiator seal key usages, flag and filler
checks), use `openWrapToken` for the privacy read and `sealWrapToken` for the
privacy write from proposal 1. Alternatively, contribute the same to gokrb5
(`gssapi.WrapToken` with confidentiality) and depend on it; that is the
better home, but gokrb5 has been quiet since v8.4.4.

**Patch summary.** `internal/rpc/wrap_token_sealed.go` (148 lines, new),
plus the privacy branch of `readResponse`. Round-trip and known-answer tests
against tokens captured from a Java peer would accompany it.

---

## 3. NameNode inotify: `GetEditsFromTxID`

**Problem.** There is no way to follow a NameNode's edit log from Go. The
generated `inotify.pb.go` is already in the tree, but nothing calls
`getEditsFromTxid` or decodes its events, so a client that needs to know
what changed (replication, indexing, audit) has to poll the namespace.

**Proposed API.**

```go
// GetEditsFromTxID returns the edit-log events from txID onward, as the
// Java DFSInotifyEventInputStream sees them. Requires superuser.
func (c *Client) GetEditsFromTxID(txID int64) (*InotifyEdits, error)

type InotifyEdits struct {
	Batches                       []InotifyEventBatch
	FirstTxID, LastTxID, SyncTxID int64
}
type InotifyEventBatch struct {
	TxID   int64
	Events []InotifyEvent // Type and raw Contents
}

// DecodeInotifyEvent decodes one event: Kind (CREATE, CLOSE, APPEND,
// RENAME, METADATA, UNLINK, TRUNCATE), INodeKind, Path, DestPath, FileSize,
// Timestamp. An unknown type comes back as UNKNOWN rather than an error.
func DecodeInotifyEvent(event InotifyEvent) (DecodedInotifyEvent, error)
```

**Patch summary.** `inotify.go` (198 lines, new), with tests for batch/range
conversion, rejection of batches outside the reported range, decoding of
each event type, rejection of malformed known payloads, and pass-through of
unknown types. No change to existing code.

---

## 4. Encryption zones: fail closed, require a key, and expose the zone

**Problem.** v2.12.0's transparent encryption reads and writes encrypted
files correctly, but a caller cannot:

- insist that a file it creates is encrypted — if the target directory is
  not in a zone, `Create` silently writes plaintext;
- insist on *which* zone key — a zone rebuilt under the wrong key passes;
- learn whether a file is in a zone, and under which key, without reaching
  through `FileInfo.Sys()` into `internal/protocol/hadoop_hdfs`, which an
  importer cannot name;
- choose the KMS. The built-in client takes the KMS from the NameNode's
  key-provider URI and an SPN derived from its URL, which does not fit a
  process that talks to two clusters' KMSs, a KMS behind a different name,
  or one that needs its own HTTP client (TLS roots, timeouts).

**Proposed API.**

```go
type ClientOptions struct {
	// ...
	// RequireEncryption fails Create and Append when the namenode returns
	// no encryption-zone metadata for the file.
	RequireEncryption bool
	// ExpectedEncryptionKey fails Create and Append unless the file's zone
	// uses this key name. Empty disables the check.
	ExpectedEncryptionKey string
	// EDEKDecryptor, if set, decrypts EDEKs in place of the built-in KMS
	// client.
	EDEKDecryptor EDEKDecryptor
}

type FileEncryptionInfo struct {
	KeyName, KeyVersionName string
	IV, EncryptedDataKey    []byte
}

type EDEKDecryptor interface {
	DecryptEDEK(info FileEncryptionInfo) ([]byte, error)
}

// EncryptionInfo reports the file's encryption metadata and whether it is
// in an encryption zone.
func (fi *FileInfo) EncryptionInfo() (FileEncryptionInfo, bool)
```

The checks run in `createFileWithOptions` and `Append` before any KMS call;
a failed `Create` removes the file as the existing KMS-failure path does, a
failed `Append` releases the lease. `kmsGetKey` calls the decryptor when one
is set and validates the returned key length as `kmsDecrypt` does.

**Patch summary.** `client.go` +34, `kms.go` +56, `file_writer.go` +10,
`stat.go` +15. Tests: the decryptor's key and the file's IV drive the
AES-CTR stream at arbitrary offsets; decryptor errors, wrong key sizes and
unknown suites fail; with no decryptor and no key provider the file fails;
`RequireEncryption` and `ExpectedEncryptionKey` accept and refuse as
documented; `EncryptionInfo` returns a copy and reports unencrypted files.
These could be filed as up to three separate pull requests (fail-closed
options; `FileInfo.EncryptionInfo`; the decryptor hook), smallest first.
