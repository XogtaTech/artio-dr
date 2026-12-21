package main

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
)

// runVerifyJournal checks WORM journal objects, downloaded from the store, with
// the journal key: `artio-drd verify-journal <file>...`. Each file keeps the
// name it had in the store, because the chain is seeded from it. Any journal
// that is empty, cut short, edited, reordered, renamed or sealed under another
// key fails, and so does the whole command.
func runVerifyJournal(args []string, stdout, stderr io.Writer) int {
	files, err := secretenv.Flags(args)
	if err != nil {
		fmt.Fprintln(stderr, "artio-drd:", err)
		return 2
	}
	for _, f := range files {
		if strings.HasPrefix(f, "-") {
			fmt.Fprintf(stderr, "artio-drd verify-journal: unknown option %s\n", f)
			files = nil
			break
		}
	}
	if len(files) == 0 {
		fmt.Fprintln(stderr, "usage: artio-drd verify-journal [-allow-env-secrets] <journal.jsonl>...")
		fmt.Fprintf(stderr, "  the key is read from %s_FILE\n", replication.JournalKeySecret)
		return 2
	}
	key, err := secretenv.Get(replication.JournalKeySecret)
	if err != nil {
		fmt.Fprintln(stderr, "artio-drd:", err)
		return 2
	}
	if err := replication.ValidateJournalKey([]byte(key)); err != nil {
		fmt.Fprintln(stderr, "artio-drd:", err)
		return 2
	}
	failed := 0
	for _, file := range files {
		body, err := os.ReadFile(file) // #nosec G304 G703 -- a journal the operator names on the command line, read with their own permissions
		if err != nil {
			fmt.Fprintln(stderr, "artio-drd:", err)
			failed++
			continue
		}
		entries, err := replication.VerifyJournal(filepath.Base(file), body, []byte(key))
		if err != nil {
			fmt.Fprintf(stderr, "FAIL %s: %v\n", file, err)
			failed++
			continue
		}
		fmt.Fprintf(stdout, "OK   %s: %d entries, sealed\n", file, entries)
	}
	if failed > 0 {
		fmt.Fprintf(stderr, "%d of %d journal(s) failed verification\n", failed, len(files))
		return 1
	}
	return 0
}
