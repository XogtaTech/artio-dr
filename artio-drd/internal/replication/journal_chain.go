package replication

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// The WORM journal's integrity chain.
//
// Every line carries chain_n = HMAC-SHA256(key, chain_{n-1} || entry), where
// entry is the line's JSON without its chain field and chain_0 is the journal
// object's name. The last line is a seal:
//
//	{"op":"SEAL","alg":"HMAC-SHA256","keyId":"…","object":"<name>","entries":N,"chain":"…"}
//
// chained like any other line. So an edited, removed, inserted or reordered
// line, a journal moved to another object name, and a journal cut short — the
// seal gone, or N disagreeing with what is there — all fail verification, and
// none of it can be recomputed without the key.
//
// The key is a secret of its own (JournalKeySecret), held in the vault and
// never one of the storage credentials the writer uses: whoever can write the
// journal objects must not thereby be able to re-sign them. The key makes the
// journal tamper-evident; preventing deletion of a whole journal object is the
// store's job (S3 Object Lock in compliance mode, Azure immutable blob policy,
// GCS bucket lock).
//
// artio-dr-common's WormJournalChain writes and reads the same format.

// JournalKeySecret names the journal key: read from JournalKeySecret_FILE (a
// file the vault agent renders), or the variable itself under
// -allow-env-secrets.
const JournalKeySecret = "ARTIO_DR_JOURNAL_HMAC_KEY" // #nosec G101 -- the name of the variable, not a credential

// MinJournalKeyBytes is the shortest key accepted: HMAC-SHA256's block of
// strength, 256 bits.
const MinJournalKeyBytes = 32

const (
	journalAlg   = "HMAC-SHA256"
	journalSeal  = "SEAL"
	chainField   = `,"chain":"`
	keyIDContext = "artio-dr worm journal key id"
)

// ValidateJournalKey refuses a missing or short key.
func ValidateJournalKey(key []byte) error {
	if len(key) == 0 {
		return fmt.Errorf("the WORM journal needs an HMAC key: set %s_FILE to a file holding "+
			"at least %d bytes, rendered from the vault", JournalKeySecret, MinJournalKeyBytes)
	}
	if len(key) < MinJournalKeyBytes {
		return fmt.Errorf("the WORM journal key is %d bytes; at least %d are required",
			len(key), MinJournalKeyBytes)
	}
	return nil
}

// JournalKeyID names a key without revealing it, so a verifier can say a
// journal was sealed under a different key rather than only that it fails.
func JournalKeyID(key []byte) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(keyIDContext))
	return hex.EncodeToString(mac.Sum(nil)[:8])
}

func chainNext(key []byte, previous, entry string) string {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(previous))
	mac.Write([]byte(entry))
	return hex.EncodeToString(mac.Sum(nil))
}

type journalSealEntry struct {
	Op      string `json:"op"`
	Alg     string `json:"alg"`
	KeyID   string `json:"keyId"`
	Object  string `json:"object"`
	Entries int    `json:"entries"`
}

func sealLine(objectName string, entries int, key []byte) string {
	encoded, _ := json.Marshal(journalSealEntry{
		Op: journalSeal, Alg: journalAlg, KeyID: JournalKeyID(key),
		Object: objectName, Entries: entries,
	})
	return string(encoded)
}

// SealJournal renders entries (JSON objects, one per line) as a chained,
// sealed journal body. The caller has validated the key.
func SealJournal(objectName string, entries []string, key []byte) string {
	var body strings.Builder
	chain := objectName
	write := func(entry string) {
		chain = chainNext(key, chain, entry)
		body.WriteString(entry[:len(entry)-1])
		body.WriteString(chainField)
		body.WriteString(chain)
		body.WriteString("\"}\n")
	}
	for _, entry := range entries {
		write(strings.TrimSuffix(entry, "\n"))
	}
	write(sealLine(objectName, len(entries), key))
	return body.String()
}

// ErrJournalIntegrity is wrapped by every verification failure.
var ErrJournalIntegrity = errors.New("WORM journal integrity check failed")

func integrity(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrJournalIntegrity, fmt.Sprintf(format, args...))
}

// VerifyJournal checks one journal object, named objectName, against key and
// returns how many operation entries it holds. It refuses an empty journal, a
// journal without its seal or with lines after it, an entry count that
// disagrees, any chain value that does not match, and a missing key.
func VerifyJournal(objectName string, body []byte, key []byte) (int, error) {
	if err := ValidateJournalKey(key); err != nil {
		return 0, err
	}
	text := string(body)
	if strings.TrimSpace(text) == "" {
		return 0, integrity("journal %s is empty", objectName)
	}
	if !strings.HasSuffix(text, "\n") {
		return 0, integrity("journal %s ends mid-line: it was cut short", objectName)
	}
	all := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	chain := objectName
	for index, line := range all {
		cut := strings.LastIndex(line, chainField)
		if cut <= 0 || !strings.HasSuffix(line, "\"}") {
			return 0, integrity("journal %s line %d carries no chain value", objectName, index+1)
		}
		entry := line[:cut] + "}"
		claimed := line[cut+len(chainField) : len(line)-2]
		if !json.Valid([]byte(entry)) {
			return 0, integrity("journal %s line %d is not a JSON object", objectName, index+1)
		}
		chain = chainNext(key, chain, entry)
		if !hmac.Equal([]byte(chain), []byte(claimed)) {
			return 0, integrity("journal %s line %d does not match the chain: the line was edited, "+
				"removed, inserted or reordered, the object was renamed, or it was sealed with "+
				"another key", objectName, index+1)
		}
		var op struct {
			Op string `json:"op"`
		}
		if err := json.Unmarshal([]byte(entry), &op); err != nil {
			return 0, integrity("journal %s line %d: %v", objectName, index+1, err)
		}
		last := index == len(all)-1
		if op.Op == journalSeal {
			if !last {
				return 0, integrity("journal %s has lines after its seal", objectName)
			}
			var seal journalSealEntry
			decoder := json.NewDecoder(strings.NewReader(entry))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&seal); err != nil {
				return 0, integrity("journal %s seal: %v", objectName, err)
			}
			if seal.Alg != journalAlg || seal.Object != objectName || seal.Entries != index ||
				seal.KeyID != JournalKeyID(key) {
				return 0, integrity("journal %s seal does not describe this journal "+
					"(alg %q, object %q, entries %d of %d)", objectName, seal.Alg, seal.Object,
					seal.Entries, index)
			}
			return index, nil
		}
		if last {
			return 0, integrity("journal %s has no seal: it was cut short", objectName)
		}
	}
	return 0, integrity("journal %s has no seal", objectName)
}
