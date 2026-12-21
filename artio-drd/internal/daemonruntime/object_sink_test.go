package daemonruntime

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net"
	"os"
	"path/filepath"
	"strings"

	"testing"
	"time"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/daemonconfig"
)

// buildObjectStoreSink is where a YAML sink becomes a live client, and a
// mistake there — the wrong backend, a credential read from the wrong field —
// only shows up against a real service. These drive it end to end against the
// emulators rather than asserting on the struct it returns.
//
// Backend selection is by kind, except for GCS, where it depends on which
// credential is configured: HMAC interoperability keys keep the S3 client, a
// Google credential takes the native JSON API.

const azuriteAddr = "127.0.0.1:10000"

func requireAzurite(t *testing.T) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", azuriteAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("azurite not reachable at %s", azuriteAddr)
	}
	conn.Close()
}

func adlsSinkConfig() daemonconfig.SinkConfig {
	return daemonconfig.SinkConfig{
		Name: "cold",
		Copy: daemonconfig.HDFSCopyConfig{
			Kind:      "ADLS",
			Account:   "devstoreaccount1",
			Container: "runtime-wiring",
			Endpoint:  "http://" + azuriteAddr + "/devstoreaccount1",
			AuthType:  "sharedKey",
			Prefix:    "cold",
		},
	}
}

const azuriteKey = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="

func TestBuildObjectStoreSinkSelectsAzureBackend(t *testing.T) {
	requireAzurite(t)
	sinkConfig := adlsSinkConfig()
	sinkConfig.Copy.AccountKey = azuriteKey

	sink, err := buildObjectStoreSink(sinkConfig, nil, nil)
	if err != nil {
		t.Fatalf("build ADLS sink: %v", err)
	}
	client, ok := sink.Store.(*cloud.AzureClient)
	if !ok {
		t.Fatalf("ADLS sink got a %T backend, want *cloud.AzureClient", sink.Store)
	}
	if client.Container() != "runtime-wiring" {
		t.Fatalf("container = %q", client.Container())
	}

	// Prove the credential actually reached the client, not just the struct.
	ctx := context.Background()
	if err := client.CreateContainer(ctx); err != nil {
		t.Fatalf("configured client cannot reach the container: %v", err)
	}
	if err := client.Put(ctx, "cold/probe.txt", []byte("wired"), ""); err != nil {
		t.Fatalf("configured client cannot write: %v", err)
	}
	if err := client.Delete(ctx, "cold/probe.txt"); err != nil {
		t.Fatalf("cleanup: %v", err)
	}
}

// Credentials belong in a secret store, not in YAML, so the standard Azure
// variables have to work — in their file form, AZURE_STORAGE_KEY_FILE, which
// is how a Kubernetes or Vault-injected secret reaches the process.
func TestBuildObjectStoreSinkReadsAzureEnvironment(t *testing.T) {
	requireAzurite(t)
	keyFile := filepath.Join(t.TempDir(), "azure-storage-key")
	if err := os.WriteFile(keyFile, []byte(azuriteKey), 0o400); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AZURE_STORAGE_KEY_FILE", keyFile)

	sink, err := buildObjectStoreSink(adlsSinkConfig(), nil, nil)
	if err != nil {
		t.Fatalf("build ADLS sink from the environment: %v", err)
	}
	client := sink.Store.(*cloud.AzureClient)
	if err := client.CreateContainer(context.Background()); err != nil {
		t.Fatalf("client built from AZURE_STORAGE_KEY_FILE cannot authenticate: %v", err)
	}
}

// The S3 kinds must keep getting the S3 client — the branch has two sides.
func TestBuildObjectStoreSinkStillSelectsS3(t *testing.T) {
	sink, err := buildObjectStoreSink(daemonconfig.SinkConfig{
		Name: "warm",
		Copy: daemonconfig.HDFSCopyConfig{
			Kind: "S3COMPAT", Bucket: "b", Endpoint: "http://minio:9000",
			AccessKeyID: "k", SecretAccessKey: "s",
		},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build S3 sink: %v", err)
	}
	if _, ok := sink.Store.(*cloud.S3Client); !ok {
		t.Fatalf("S3COMPAT sink got a %T backend, want *cloud.S3Client", sink.Store)
	}
}

func TestBuildObjectStoreSinkCarriesWORMSettings(t *testing.T) {
	sinkConfig := adlsSinkConfig()
	sinkConfig.Copy.AccountKey = azuriteKey
	sinkConfig.Copy.WriteMode = "WORM"
	sinkConfig.Copy.WormJournalPrefix = "_journal"
	journalKeyFile(t, "a-vault-rendered-journal-key-0123456789")

	sink, err := buildObjectStoreSink(sinkConfig, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !sink.WORM || sink.JournalPrefix != "_journal" {
		t.Fatalf("WORM settings lost: WORM=%v prefix=%q", sink.WORM, sink.JournalPrefix)
	}
}

// ── GCS backend selection ─────────────────────────────────────────────────

const fakeGCSAddr = "127.0.0.1:4443"

func requireFakeGCS(t *testing.T) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fakeGCSAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("fake-gcs-server not reachable at %s", fakeGCSAddr)
	}
	conn.Close()
}

// The whole point of the auth-mode chain: a configuration written before the
// native client existed must keep going through the S3 client, unedited.
func TestBuildObjectStoreSinkKeepsHMACGCSOnTheS3Client(t *testing.T) {
	sink, err := buildObjectStoreSink(daemonconfig.SinkConfig{
		Name: "cold",
		Copy: daemonconfig.HDFSCopyConfig{
			Kind: "GCS", Bucket: "b",
			Endpoint:    "https://storage.googleapis.com",
			AccessKeyID: "k", SecretAccessKey: "s",
		},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build HMAC GCS sink: %v", err)
	}
	if _, ok := sink.Store.(*cloud.S3Client); !ok {
		t.Fatalf("GCS with HMAC keys got a %T backend, want *cloud.S3Client", sink.Store)
	}
}

func TestBuildObjectStoreSinkSelectsNativeGCS(t *testing.T) {
	requireFakeGCS(t)
	keyPath := writeServiceAccountKey(t)

	sink, err := buildObjectStoreSink(daemonconfig.SinkConfig{
		Name: "cold",
		Copy: daemonconfig.HDFSCopyConfig{
			Kind: "GCS", Bucket: "runtime-wiring-gcs",
			Endpoint:          "http://" + fakeGCSAddr,
			ServiceAccountKey: keyPath,
			Prefix:            "cold",
		},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build native GCS sink: %v", err)
	}
	client, ok := sink.Store.(*cloud.GCSClient)
	if !ok {
		t.Fatalf("GCS with a service account got a %T backend, want *cloud.GCSClient", sink.Store)
	}
	if client.Bucket() != "runtime-wiring-gcs" {
		t.Fatalf("bucket = %q", client.Bucket())
	}
}

// A missing or unreadable key must fail at construction, naming the path —
// not later as an opaque auth failure against a live bucket.
func TestBuildObjectStoreSinkReportsMissingGCSKey(t *testing.T) {
	_, err := buildObjectStoreSink(daemonconfig.SinkConfig{
		Name: "cold",
		Copy: daemonconfig.HDFSCopyConfig{
			Kind: "GCS", Bucket: "b",
			ServiceAccountKey: "/nonexistent/key.json",
		},
	}, nil, nil)
	if err == nil {
		t.Fatal("expected a missing service account key to fail")
	}
	if !strings.Contains(err.Error(), "/nonexistent/key.json") {
		t.Fatalf("error should name the key path, got: %v", err)
	}
}

func TestBuildObjectStoreSinkSelectsMetadataGCS(t *testing.T) {
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	sink, err := buildObjectStoreSink(daemonconfig.SinkConfig{
		Name: "cold",
		Copy: daemonconfig.HDFSCopyConfig{Kind: "GCS", Bucket: "b"},
	}, nil, nil)
	if err != nil {
		t.Fatalf("build workload-identity GCS sink: %v", err)
	}
	if _, ok := sink.Store.(*cloud.GCSClient); !ok {
		t.Fatalf("workload-identity GCS got a %T backend", sink.Store)
	}
}

// writeServiceAccountKey produces a real RSA key file, so the client's parsing
// and signing path is exercised rather than stubbed.
func writeServiceAccountKey(t *testing.T) string {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_rsa_key.use-of-weak-rsa-key -- test only; a throwaway key for a fake service-account signer
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"client_email": "artio-dr@test.iam.gserviceaccount.com",
		"private_key":  string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})),
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "gcs-key.json")
	if err := os.WriteFile(path, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}
