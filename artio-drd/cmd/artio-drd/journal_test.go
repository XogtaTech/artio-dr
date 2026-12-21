package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
)

func setJournalKey(t *testing.T, key string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "k")
	if err := os.WriteFile(path, []byte(key), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(replication.JournalKeySecret+"_FILE", path)
	secretenv.Configure(true)
	t.Cleanup(func() { secretenv.Configure(true) })
}

func TestVerifyJournalCommand(t *testing.T) {
	key := "verify-journal-command-key-0123456789"
	setJournalKey(t, key)
	dir := t.TempDir()
	name := "1700000000000-aa.jsonl"
	good := replication.SealJournal(name, []string{`{"op":"DELETE","txId":1,"logical":"/w/a","bytes":-1,"ts":1}`}, []byte(key))
	goodPath := filepath.Join(dir, name)
	if err := os.WriteFile(goodPath, []byte(good), 0o600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	if code := runVerifyJournal([]string{goodPath}, &out, &errOut); code != 0 {
		t.Fatalf("intact journal: exit %d: %s", code, errOut.String())
	}

	badDir := t.TempDir()
	tampered := filepath.Join(badDir, name)
	if err := os.WriteFile(tampered, []byte(strings.Replace(good, `"op":"DELETE"`, `"op":"MKDIR"`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	empty := filepath.Join(badDir, "1700000000001-bb.jsonl")
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{tampered, empty} {
		out.Reset()
		errOut.Reset()
		if code := runVerifyJournal([]string{goodPath, bad}, &out, &errOut); code != 1 {
			t.Fatalf("%s: exit %d, want 1", bad, code)
		}
	}
}

func TestVerifyJournalCommandNeedsKey(t *testing.T) {
	t.Setenv(replication.JournalKeySecret+"_FILE", "")
	secretenv.Configure(true)
	t.Cleanup(func() { secretenv.Configure(true) })
	var out, errOut bytes.Buffer
	if code := runVerifyJournal([]string{"x.jsonl"}, &out, &errOut); code != 2 {
		t.Fatalf("ran without a key: exit %d", code)
	}
}
