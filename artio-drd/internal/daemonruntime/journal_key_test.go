package daemonruntime

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
	"github.com/xogtatech/artio-dr/artio-drd/internal/replication"
	"github.com/xogtatech/artio-dr/artio-drd/internal/secretenv"
)

func wormS3Sink(secret string) daemonconfig.SinkConfig {
	return daemonconfig.SinkConfig{
		Name: "vault",
		Copy: daemonconfig.HDFSCopyConfig{
			Kind: "S3COMPAT", Bucket: "b", Endpoint: "http://minio:9000",
			AccessKeyID: "k", SecretAccessKey: secret,
			WriteMode: "WORM", WormJournalPrefix: "_journal",
		},
	}
}

func journalKeyFile(t *testing.T, value string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "journal.key")
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(replication.JournalKeySecret+"_FILE", path)
	secretenv.Configure(true)
	t.Cleanup(func() { secretenv.Configure(true) })
}

// A WORM sink does not start without its journal key.
func TestWORMSinkRefusesToStartWithoutJournalKey(t *testing.T) {
	t.Setenv(replication.JournalKeySecret+"_FILE", "")
	secretenv.Configure(true)
	t.Cleanup(func() { secretenv.Configure(true) })
	_, err := buildObjectStoreSink(wormS3Sink("storage-secret"), nil, nil)
	if err == nil || !strings.Contains(err.Error(), replication.JournalKeySecret) {
		t.Fatalf("WORM sink built without a journal key: err = %v", err)
	}
}

func TestWORMSinkRefusesShortJournalKey(t *testing.T) {
	journalKeyFile(t, "too-short")
	if _, err := buildObjectStoreSink(wormS3Sink("storage-secret"), nil, nil); err == nil {
		t.Fatal("WORM sink built with a 9-byte journal key")
	}
}

// The key must be its own secret, not the credential that writes the journal.
func TestWORMSinkRefusesJournalKeyEqualToStorageCredential(t *testing.T) {
	shared := "the-same-secret-used-twice-0123456789"
	journalKeyFile(t, shared)
	_, err := buildObjectStoreSink(wormS3Sink(shared), nil, nil)
	if err == nil || !strings.Contains(err.Error(), "separate secret") {
		t.Fatalf("journal key equal to the storage secret accepted: err = %v", err)
	}
	if strings.Contains(err.Error(), shared) {
		t.Fatal("the refusal printed the secret")
	}
}

func TestWORMSinkCarriesJournalKey(t *testing.T) {
	key := "a-vault-rendered-journal-key-0123456789"
	journalKeyFile(t, key)
	sink, err := buildObjectStoreSink(wormS3Sink("storage-secret"), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(sink.JournalKey) != key {
		t.Fatal("the journal key did not reach the sink")
	}
}

// OVERWRITE sinks keep no journal and need no key.
func TestOverwriteSinkNeedsNoJournalKey(t *testing.T) {
	t.Setenv(replication.JournalKeySecret+"_FILE", "")
	secretenv.Configure(true)
	cfg := wormS3Sink("storage-secret")
	cfg.Copy.WriteMode = ""
	if _, err := buildObjectStoreSink(cfg, nil, nil); err != nil {
		t.Fatal(err)
	}
}
