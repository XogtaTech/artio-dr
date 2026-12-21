package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

// The WORM journal is the only record of a delete or a rename on an immutable
// store, so its integrity check has to hold against someone who can write the
// journal objects: an unkeyed hash chain is recomputed by whoever edits the
// file, and an empty or cut-short journal must never read as a clean history.

var testJournalKey = []byte("artio-dr-journal-test-key-0123456789abcdef")

// journalFixture writes three operations through a keyed WORM sink and returns
// the journal's object name and body.
func journalFixture(t *testing.T) (string, string) {
	t.Helper()
	fake := newFakeS3(t)
	sink := &ObjectSink{
		Store: fake.client(t), Reader: mapReader{"/w/a": "a"},
		WORM: true, JournalPrefix: "_j", JournalKey: testJournalKey,
	}
	ctx := context.Background()
	for _, op := range []Operation{
		{TxID: 1, Kind: OperationCopy, SourcePath: "/w/a"},
		{TxID: 2, Kind: OperationRename, SourcePath: "/w/a", DestPath: "/w/b"},
		{TxID: 3, Kind: OperationDelete, SourcePath: "/w/b"},
	} {
		if err := sink.Apply(ctx, op); err != nil {
			t.Fatalf("apply %s: %v", op.Kind, err)
		}
	}
	key, err := sink.FlushJournal(ctx)
	if err != nil {
		t.Fatalf("flush: %v", err)
	}
	body, ok := fake.get(key)
	if !ok {
		t.Fatalf("journal %s missing", key)
	}
	return strings.TrimPrefix(key, "_j/"), body
}

func lines(body string) []string {
	return strings.Split(strings.TrimSuffix(body, "\n"), "\n")
}

func join(ls []string) string { return strings.Join(ls, "\n") + "\n" }

func TestJournalVerifiesIntactWithKey(t *testing.T) {
	name, body := journalFixture(t)
	n, err := VerifyJournal(name, []byte(body), testJournalKey)
	if err != nil {
		t.Fatalf("intact journal refused: %v", err)
	}
	if n != 3 {
		t.Fatalf("verified %d entries, want 3", n)
	}
	if got := lines(body); !strings.Contains(got[len(got)-1], `"op":"SEAL"`) {
		t.Fatalf("journal does not end with a seal line: %s", got[len(got)-1])
	}
}

func TestJournalWithoutKeyIsRefusedAtFlush(t *testing.T) {
	for _, key := range [][]byte{nil, []byte("short-key")} {
		fake := newFakeS3(t)
		sink := &ObjectSink{Store: fake.client(t), Reader: mapReader{"/w/a": "a"},
			WORM: true, JournalPrefix: "_j", JournalKey: key}
		ctx := context.Background()
		if err := sink.Apply(ctx, Operation{TxID: 1, Kind: OperationDelete, SourcePath: "/w/a"}); err != nil {
			t.Fatalf("apply: %v", err)
		}
		if _, err := sink.FlushJournal(ctx); err == nil {
			t.Fatalf("a WORM journal was written with a %d-byte key; it must be refused", len(key))
		}
		if keys := fake.keysWithPrefix("_j/"); len(keys) != 0 {
			t.Fatalf("an unkeyed journal reached the store: %v", keys)
		}
	}
}

func TestJournalVerifyRefusesEmpty(t *testing.T) {
	for _, body := range []string{"", "\n", "  \n\n"} {
		if _, err := VerifyJournal("1-a.jsonl", []byte(body), testJournalKey); err == nil {
			t.Fatalf("empty journal %q verified", body)
		}
	}
}

func TestJournalVerifyRefusesTruncation(t *testing.T) {
	name, body := journalFixture(t)
	all := lines(body)
	cases := map[string][]string{
		"seal removed":            all[:len(all)-1],
		"last entry and seal cut": all[:len(all)-2],
		"middle entry removed":    append(append([]string{}, all[:1]...), all[2:]...),
		"only the seal":           all[len(all)-1:],
	}
	for label, ls := range cases {
		if _, err := VerifyJournal(name, []byte(join(ls)), testJournalKey); err == nil {
			t.Errorf("%s: truncated journal verified", label)
		}
	}
	// A partial last line — a write cut off mid-object.
	if _, err := VerifyJournal(name, []byte(body[:len(body)-20]), testJournalKey); err == nil {
		t.Error("journal cut mid-line verified")
	}
}

// unkeyedChain is the chain artio-dr wrote before the key: anyone who can
// write the journal can recompute it.
func unkeyedChain(name string, entries []string) string {
	var out strings.Builder
	chain := name
	for _, entry := range entries {
		sum := sha256.Sum256([]byte(chain + entry))
		chain = hex.EncodeToString(sum[:])
		out.WriteString(entry[:len(entry)-1] + `,"chain":"` + chain + "\"}\n")
	}
	return out.String()
}

func stripChain(line string) string {
	return line[:strings.LastIndex(line, `,"chain":"`)] + "}"
}

func TestJournalVerifyRefusesForgeries(t *testing.T) {
	name, body := journalFixture(t)
	all := lines(body)

	// An edit with the whole chain recomputed the old, unkeyed way.
	var entries []string
	for _, l := range all[:len(all)-1] {
		entries = append(entries, stripChain(l))
	}
	entries[2] = strings.Replace(entries[2], `"op":"DELETE"`, `"op":"MKDIR"`, 1)
	if _, err := VerifyJournal(name, []byte(unkeyedChain(name, entries)), testJournalKey); err == nil {
		t.Error("an edited journal with a recomputed unkeyed chain verified")
	}

	// The same edit re-sealed with a key the verifier does not hold.
	forged := SealJournal(name, entries, []byte("attacker-chosen-key-0123456789abcdef"))
	if _, err := VerifyJournal(name, []byte(forged), testJournalKey); err == nil {
		t.Error("a journal sealed with another key verified")
	}

	// An edit left with the original chain values.
	edited := append([]string{}, all...)
	edited[1] = strings.Replace(edited[1], `"op":"RENAME"`, `"op":"MKDIR"`, 1)
	if _, err := VerifyJournal(name, []byte(join(edited)), testJournalKey); err == nil {
		t.Error("an edited line verified")
	}

	// Reordered lines.
	swapped := append([]string{}, all...)
	swapped[0], swapped[1] = swapped[1], swapped[0]
	if _, err := VerifyJournal(name, []byte(join(swapped)), testJournalKey); err == nil {
		t.Error("reordered lines verified")
	}

	// A journal moved to another object name.
	if _, err := VerifyJournal("9-other.jsonl", []byte(body), testJournalKey); err == nil {
		t.Error("a journal verified under another object's name")
	}

	// Anything after the seal.
	if _, err := VerifyJournal(name, []byte(body+all[0]+"\n"), testJournalKey); err == nil {
		t.Error("a line appended after the seal verified")
	}

	// The verifier needs the key.
	for _, key := range [][]byte{nil, []byte("short")} {
		if _, err := VerifyJournal(name, []byte(body), key); err == nil {
			t.Errorf("verification ran with a %d-byte key", len(key))
		}
	}
}

// The Java engine writes and reads the same journal; this vector is repeated
// in artio-dr-common's WormJournalChainTest so the two cannot drift.
func TestJournalGoldenVector(t *testing.T) {
	entries := []string{
		`{"op":"COPY","txId":1,"logical":"/w/a","physical":"w/a","bytes":1,"sha256":"ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb","ts":1700000000000}`,
		`{"op":"DELETE","txId":2,"logical":"/w/a","bytes":-1,"ts":1700000000001}`,
	}
	got := SealJournal("1700000000000-0011223344556677.jsonl", entries, testJournalKey)
	if got != goldenJournal {
		t.Fatalf("golden journal changed:\n%s", got)
	}
	if n, err := VerifyJournal("1700000000000-0011223344556677.jsonl", []byte(got), testJournalKey); err != nil || n != 2 {
		t.Fatalf("golden journal: n=%d err=%v", n, err)
	}
}

const goldenJournal = `{"op":"COPY","txId":1,"logical":"/w/a","physical":"w/a","bytes":1,"sha256":"ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb","ts":1700000000000,"chain":"10f67ff48012b476525704d37875d2a65b641b9d22c50afed3db1a95cd4ceae4"}
{"op":"DELETE","txId":2,"logical":"/w/a","bytes":-1,"ts":1700000000001,"chain":"09f711ce63244fb0d73b0ec7649894b27997aded1bb9ca72be488b3c733c37d0"}
{"op":"SEAL","alg":"HMAC-SHA256","keyId":"a657b208020045b5","object":"1700000000000-0011223344556677.jsonl","entries":2,"chain":"edbb4fa8b667871ec785057f6b4d0ede27b37ed018d68175066e713c278155af"}
`
