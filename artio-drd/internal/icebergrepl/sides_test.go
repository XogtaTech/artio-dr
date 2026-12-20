package icebergrepl

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
	"github.com/xogtatech/artio-dr/artio-drd/internal/iceberg"
)

// The local store is the on-premises side of an any-to-any replication. It
// must read and write like the cloud stores do — including refusing keys
// that would leave the root, because a corrupted metadata location is a
// corrupted source, not a path to follow.

func newTestStore(t *testing.T) *localStore {
	t.Helper()
	root := t.TempDir()
	s, err := newLocalStore(root)
	if err != nil {
		t.Fatalf("newLocalStore: %v", err)
	}
	return s
}

func TestLocalStorePutGetRoundTrip(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	if err := s.Put(ctx, "warehouse/db/table/metadata.json", []byte(`{"a":1}`), "application/json"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	body, err := s.Get(ctx, "warehouse/db/table/metadata.json")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if string(body) != `{"a":1}` {
		t.Fatalf("round trip: got %q", body)
	}
	n, err := s.Length(ctx, "warehouse/db/table/metadata.json")
	if err != nil || n != int64(len(`{"a":1}`)) {
		t.Fatalf("Length: %d, %v", n, err)
	}
}

func TestLocalStoreMissingKeyIsErrNotFound(t *testing.T) {
	s := newTestStore(t)
	_, err := s.Get(context.Background(), "warehouse/absent.json")
	if !errors.Is(err, cloud.ErrNotFound) {
		t.Fatalf("Get absent: %v, want cloud.ErrNotFound", err)
	}
	_, err = s.Length(context.Background(), "warehouse/absent.json")
	if !errors.Is(err, cloud.ErrNotFound) {
		t.Fatalf("Length absent: %v, want cloud.ErrNotFound", err)
	}
	if ok, err := s.Exists(context.Background(), "warehouse/absent.json"); ok || err != nil {
		t.Fatalf("Exists absent: %v, %v", ok, err)
	}
}

func TestLocalStoreKeyCannotLeaveRoot(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for _, key := range []string{
		"../outside.json",
		"warehouse/../../outside.json",
		"/absolutely/../../etc/passwd",
	} {
		if _, err := s.Get(ctx, key); err == nil || strings.Contains(err.Error(), "not found") {
			t.Fatalf("Get %q: %v, want a refusal", key, err)
		}
		if err := s.Put(ctx, key, []byte("x"), ""); err == nil {
			t.Fatalf("Put %q: accepted a key that leaves the root", key)
		}
	}
}

func TestLocalStorePutStreamIsAtomic(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	payload := strings.Repeat("iceberg-record-", 10_000)
	res, err := s.PutStream(ctx, "warehouse/db/t/data.parquet", strings.NewReader(payload), "")
	if err != nil {
		t.Fatalf("PutStream: %v", err)
	}
	if res.Bytes != int64(len(payload)) {
		t.Fatalf("PutStream bytes: %d, want %d", res.Bytes, len(payload))
	}
	body, err := s.Get(ctx, "warehouse/db/t/data.parquet")
	if err != nil || string(body) != payload {
		t.Fatalf("after PutStream: %v", err)
	}
	// No temp files left beside the written one.
	entries, _ := os.ReadDir(filepath.Join(s.root, "warehouse/db/t"))
	if len(entries) != 1 {
		t.Fatalf("directory holds %d entries, want 1 (no temp files left)", len(entries))
	}
}

func TestLocalStoreGetStream(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	if err := s.Put(ctx, "a/b.bin", []byte("stream-me"), ""); err != nil {
		t.Fatal(err)
	}
	rc, err := s.GetStream(ctx, "a/b.bin")
	if err != nil {
		t.Fatalf("GetStream: %v", err)
	}
	defer rc.Close()
	body, _ := io.ReadAll(rc)
	if string(body) != "stream-me" {
		t.Fatalf("streamed %q", body)
	}
}

// openStore must accept the new kinds and refuse a local store with no root.

func TestOpenStoreLocal(t *testing.T) {
	s, err := openStore(StoreConfig{Kind: "local", Local: t.TempDir()})
	if err != nil {
		t.Fatalf("local: %v", err)
	}
	if _, ok := s.(*localStore); !ok {
		t.Fatalf("openStore local: got %T", s)
	}
	if _, err := openStore(StoreConfig{Kind: "local"}); err == nil {
		t.Fatal("local without a root: accepted")
	}
	if _, err := openStore(StoreConfig{Kind: "magnetic-tape"}); err == nil {
		t.Fatal("unknown kind: accepted")
	}
}

// An Azure store's bucket — the host the prefix rewrite and the key checks
// compare against — follows from the account and container, so a config
// need only name those two.
func TestAzureStoreBucketFollowsFromAccountAndContainer(t *testing.T) {
	got := StoreConfig{Kind: "azure", Account: "lakeacct", Container: "lake"}.normalized()
	if got.Bucket != "lake@lakeacct.dfs.core.windows.net" {
		t.Fatalf("azure bucket: %q", got.Bucket)
	}
	if got.Scheme()+"://"+got.Bucket+"/" != "abfss://lake@lakeacct.dfs.core.windows.net/" {
		t.Fatalf("azure prefix: %s://%s/", got.Scheme(), got.Bucket)
	}
	// An explicit bucket is the operator's word — a sovereign cloud's host.
	explicit := StoreConfig{Kind: "azure", Account: "a", Container: "c", Bucket: "c@a.dfs.core.usgovcloudapi.net"}.normalized()
	if explicit.Bucket != "c@a.dfs.core.usgovcloudapi.net" {
		t.Fatalf("explicit azure bucket overwritten: %q", explicit.Bucket)
	}
	// Other kinds, and an azure store with nothing to derive from, are untouched.
	for _, c := range []StoreConfig{{Kind: "s3", Bucket: "b"}, {Kind: "gcs"}, {Kind: "azure", Account: "a"}} {
		if c.normalized() != c {
			t.Fatalf("%+v changed by normalized", c)
		}
	}
}

func TestStoreScheme(t *testing.T) {
	cases := map[string]string{
		"s3": "s3", "": "s3", "gcs": "gs", "azure": "abfss", "local": "file",
	}
	for kind, want := range cases {
		if got := (StoreConfig{Kind: kind}).Scheme(); got != want {
			t.Fatalf("Scheme(%q) = %q, want %q", kind, got, want)
		}
	}
}

// The catalog kinds resolve their endpoints and credentials at open time, so
// a misconfigured replication fails at construction with a nameable error,
// not at the first dispatch.

func TestOpenCatalogUnknownKindRefused(t *testing.T) {
	if _, err := openCatalog(CatalogConfig{Kind: "hivemetastore"}, StoreConfig{}); err == nil {
		t.Fatal("unknown catalog kind: accepted")
	}
}

func TestOpenCatalogDatabricksNeedsCredentials(t *testing.T) {
	_, err := openCatalog(CatalogConfig{Kind: "databricks", URI: "https://dbc.example.cloud"}, StoreConfig{})
	if err == nil || !strings.Contains(err.Error(), "clientId") {
		t.Fatalf("databricks without credentials: %v", err)
	}
}

func TestOpenCatalogDatabricksDefaults(t *testing.T) {
	side, err := openCatalog(CatalogConfig{
		Kind: "databricks", URI: "https://dbc-a.cloud.databricks.com",
		ClientID: "id", ClientSecret: "secret",
	}, StoreConfig{})
	if err != nil {
		t.Fatalf("databricks: %v", err)
	}
	rest := side.(*restSide)
	if rest.cat.URI != "https://dbc-a.cloud.databricks.com/api/2.1/unity-catalog/iceberg-rest" {
		t.Fatalf("databricks URI: %s", rest.cat.URI)
	}
	if rest.cat.Tokens == nil {
		t.Fatal("databricks: no token source built")
	}
}

func TestOpenCatalogSnowflakeDefaults(t *testing.T) {
	side, err := openCatalog(CatalogConfig{
		Kind: "snowflake", URI: "https://acme.snowflakecomputing.com",
		ClientID: "id", ClientSecret: "secret",
	}, StoreConfig{})
	if err != nil {
		t.Fatalf("snowflake: %v", err)
	}
	rest := side.(*restSide)
	if rest.cat.URI != "https://acme.snowflakecomputing.com/api/iceberg/v1" {
		t.Fatalf("snowflake URI: %s", rest.cat.URI)
	}
}

func TestOpenCatalogBigLakeDefaults(t *testing.T) {
	side, err := openCatalog(CatalogConfig{
		Kind: "biglake", Project: "finance",
		ServiceAccountKey: "testdata/no-such-key.json",
	}, StoreConfig{})
	// The key is read at open time: an absent key is an open-time error,
	// which is the point — fail at construction.
	if err == nil || !strings.Contains(err.Error(), "catalog key") {
		t.Fatalf("biglake with an absent key: %v, want an open-time refusal", err)
	}
	_ = side
}

// The OAuth token source mints with client credentials and caches until
// near expiry; a static source passes its token through untouched.

func TestOAuthTokenSourceMintsAndCaches(t *testing.T) {
	var calls int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if err := r.ParseForm(); err != nil {
			t.Errorf("parse form: %v", err)
		}
		if got := r.Form.Get("grant_type"); got != "client_credentials" {
			t.Errorf("grant_type = %q", got)
		}
		if got := r.Form.Get("client_id"); got != "id" {
			t.Errorf("client_id = %q", got)
		}
		if got := r.Form.Get("client_secret"); got != "secret" {
			t.Errorf("client_secret = %q", got)
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"access_token":"tok-%d","expires_in":3600,"token_type":"Bearer"}`, calls) // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
	}))
	defer srv.Close()

	src := iceberg.NewOAuthTokenSource(srv.URL, "id", "secret", "all-apis")
	first, err := src.Token(context.Background())
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	second, err := src.Token(context.Background())
	if err != nil {
		t.Fatalf("Token again: %v", err)
	}
	if first != second || first != "tok-1" {
		t.Fatalf("cache: %q then %q", first, second)
	}
	if calls != 1 {
		t.Fatalf("token endpoint called %d times, want 1 (cached)", calls)
	}
}

func TestStaticTokenSource(t *testing.T) {
	src := iceberg.NewStaticTokenSource("pre-minted")
	got, err := src.Token(context.Background())
	if err != nil || got != "pre-minted" {
		t.Fatalf("static token: %q, %v", got, err)
	}
}

// Half a client credential is refused by name. It used to fall through to
// Google tokens, and the catalog's 401 named nothing.
func TestOpenCatalogRESTHalfACredentialIsRefusedByName(t *testing.T) {
	_, err := openCatalog(CatalogConfig{
		Kind: "rest", URI: "https://polaris.example/api/catalog", ClientID: "id",
		TokenURL: "https://polaris.example/api/catalog/v1/oauth/tokens",
	}, StoreConfig{})
	if err == nil || !strings.Contains(err.Error(), "clientSecret is required") {
		t.Fatalf("rest with clientId only: %v", err)
	}
	_, err = openCatalog(CatalogConfig{
		Kind: "rest", URI: "https://polaris.example/api/catalog", ClientSecret: "secret",
		TokenURL: "https://polaris.example/api/catalog/v1/oauth/tokens",
	}, StoreConfig{})
	if err == nil || !strings.Contains(err.Error(), "clientId is required") {
		t.Fatalf("rest with clientSecret only: %v", err)
	}
}

func TestOpenCatalogRESTWithClientCredentials(t *testing.T) {
	// Polaris and other self-hosted REST catalogs: the client-credentials
	// grant against the server's own token URL, which must be named.
	_, err := openCatalog(CatalogConfig{
		Kind: "rest", URI: "https://polaris.example/api/catalog",
		ClientID: "id", ClientSecret: "secret",
	}, StoreConfig{})
	if err == nil || !strings.Contains(err.Error(), "tokenUrl") {
		t.Fatalf("rest with credentials and no tokenUrl: %v", err)
	}
	side, err := openCatalog(CatalogConfig{
		Kind: "rest", URI: "https://polaris.example/api/catalog",
		ClientID: "id", ClientSecret: "secret",
		TokenURL: "https://polaris.example/api/catalog/v1/oauth/tokens", Scope: "PRINCIPAL_ROLE:ALL",
	}, StoreConfig{})
	if err != nil {
		t.Fatalf("rest with credentials: %v", err)
	}
	rest := side.(*restSide)
	if _, ok := rest.cat.Tokens.(*cloud.GoogleTokenSource); ok {
		t.Fatal("rest with client credentials built a Google token source")
	}
	if rest.cat.URI != "https://polaris.example/api/catalog" {
		t.Fatalf("rest URI: %s", rest.cat.URI)
	}
	side, err = openCatalog(CatalogConfig{Kind: "rest", URI: "https://polaris.example/api/catalog", AccessToken: "t"}, StoreConfig{})
	if err != nil {
		t.Fatalf("rest with access token: %v", err)
	}
	if _, ok := side.(*restSide).cat.Tokens.(*cloud.GoogleTokenSource); ok {
		t.Fatal("rest with an access token built a Google token source")
	}
}

func TestOpenCatalogRESTWithoutAuthTakesNoCredentials(t *testing.T) {
	// A self-hosted catalog with no authentication (Nessie, the Iceberg REST
	// fixture): no token source at all, so no Authorization header and no
	// call to Google's metadata server.
	side, err := openCatalog(CatalogConfig{Kind: "rest", URI: "http://127.0.0.1:8181", Auth: "none"}, StoreConfig{})
	if err != nil {
		t.Fatalf("rest with auth none: %v", err)
	}
	if rest := side.(*restSide); rest.cat.Tokens != nil || rest.cat.URI != "http://127.0.0.1:8181" {
		t.Fatalf("rest with auth none: tokens %T, uri %s", rest.cat.Tokens, rest.cat.URI)
	}
	if _, err := openCatalog(CatalogConfig{Kind: "rest", URI: "http://x", Auth: "none", AccessToken: "t"}, StoreConfig{}); err == nil ||
		!strings.Contains(err.Error(), "credentials are given too") {
		t.Fatalf("auth none with a token: %v", err)
	}
	if _, err := openCatalog(CatalogConfig{Kind: "biglake", Auth: "none"}, StoreConfig{}); err == nil ||
		!strings.Contains(err.Error(), "rest catalog only") {
		t.Fatalf("biglake with auth none: %v", err)
	}
	if _, err := openCatalog(CatalogConfig{Kind: "rest", URI: "http://x", Auth: "basic"}, StoreConfig{}); err == nil ||
		!strings.Contains(err.Error(), "is not none") {
		t.Fatalf("an unknown auth: %v", err)
	}
}
