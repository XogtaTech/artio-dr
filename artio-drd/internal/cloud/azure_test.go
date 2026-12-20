package cloud

import (
	"bytes"
	"context"
	"crypto/sha256"

	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only; random names for emulator buckets and containers, not secrets
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The well-known Azurite development account. Not a secret: it is published in
// the emulator's own documentation and works only against the emulator.
const (
	azuriteAccount = "devstoreaccount1"
	azuriteKey     = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
	azuriteAddr    = "127.0.0.1:10000"
)

// ── unit tests: signing shape ─────────────────────────────────────────────

func TestAzureStringToSignShape(t *testing.T) {
	client := sharedKeyClient(t, "https://acct.blob.core.windows.net")

	req, err := client.newRequest(context.Background(), http.MethodPut, "a/b.dat",
		nil, []byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("Content-MD5", "abc==")
	req.Header.Set("x-ms-blob-type", "BlockBlob")
	// Pin the date so the expectation is stable.
	req.Header.Set("x-ms-date", "Mon, 01 Jan 2024 00:00:00 GMT")

	got := client.stringToSign(req, "/warehouse/a/b.dat", "", []byte("hello"))
	want := strings.Join([]string{
		"PUT", "", "", "5", "abc==", "text/plain", "", "", "", "", "", "",
	}, "\n") + "\n" +
		"x-ms-blob-type:BlockBlob\n" +
		"x-ms-date:Mon, 01 Jan 2024 00:00:00 GMT\n" +
		"x-ms-version:" + azureAPIVersion + "\n" +
		"/acct/warehouse/a/b.dat"

	if got != want {
		t.Fatalf("string to sign mismatch\n got: %q\nwant: %q", got, want)
	}
}

// A zero-length body must sign Content-Length as an empty field, not "0".
// Getting this wrong authenticates every request with a body and rejects every
// request without one — a failure that looks like a broken credential.
func TestAzureEmptyBodySignsBlankContentLength(t *testing.T) {
	client := sharedKeyClient(t, "https://acct.blob.core.windows.net")
	req, err := client.newRequest(context.Background(), http.MethodDelete, "x.dat", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("x-ms-date", "Mon, 01 Jan 2024 00:00:00 GMT")

	got := client.stringToSign(req, "/warehouse/x.dat", "", nil)
	if !strings.HasPrefix(got, "DELETE\n\n\n\n") {
		t.Fatalf("expected blank Content-Length field, got %q", firstLines(got, 5))
	}
}

func TestAzureCanonicalResourceIncludesSortedQuery(t *testing.T) {
	client := sharedKeyClient(t, "https://acct.blob.core.windows.net")
	got := client.canonicalResource("/warehouse/dir/f.dat", "comp=block&blockid=MDAw")
	want := "/acct/warehouse/dir/f.dat\nblockid:MDAw\ncomp:block"
	if got != want {
		t.Fatalf("canonical resource\n got: %q\nwant: %q", got, want)
	}
}

func TestAzureContainerResourceHasNoTrailingSlash(t *testing.T) {
	client := sharedKeyClient(t, "https://acct.blob.core.windows.net")
	if got := client.canonicalResource("/warehouse", "restype=container"); got !=
		"/acct/warehouse\nrestype:container" {
		t.Fatalf("container canonical resource = %q", got)
	}
	if got := client.blobURL("").String(); got !=
		"https://acct.blob.core.windows.net/warehouse" {
		t.Fatalf("container URL = %q", got)
	}
}

// Block ids for one blob must all decode to the same length. Variable-width ids
// are accepted through block 9 and rejected at block 10, so a bug here only
// shows up on files over 160 MiB.
func TestAzureBlockIDsAreFixedWidth(t *testing.T) {
	width := len(azureBlockID(0))
	for _, index := range []int{1, 9, 10, 99, 100, 12345, azureMaxBlocks - 1} {
		if got := len(azureBlockID(index)); got != width {
			t.Fatalf("block id %d has width %d, want %d", index, got, width)
		}
	}
	if azureBlockID(0) == azureBlockID(1) {
		t.Fatal("block ids are not unique")
	}
}

// ── unit tests: auth modes ────────────────────────────────────────────────

func TestAzureSASGoesInTheURLNotTheHeader(t *testing.T) {
	var gotQuery, gotAuth string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	client, err := NewAzureClient(AzureConfig{
		Account: "acct", Container: "warehouse", Endpoint: server.URL,
		Auth: AzureAuthSAS, SASToken: "?sv=2021-08-06&sig=abc%2Bdef&se=2030-01-01",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Put(context.Background(), "f.dat", []byte("x"), ""); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "" {
		t.Fatalf("SAS request carried an Authorization header: %q", gotAuth)
	}
	for _, want := range []string{"sv=2021-08-06", "sig=abc%2Bdef", "se=2030-01-01"} {
		if !strings.Contains(gotQuery, want) {
			t.Fatalf("query %q missing %q", gotQuery, want)
		}
	}
}

// The SAS token must survive alongside the operation's own parameters —
// dropping comp/blockid would turn a block upload into a whole-blob overwrite.
func TestAzureSASMergesWithOperationQuery(t *testing.T) {
	var gotQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotQuery = r.URL.RawQuery
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	client, err := NewAzureClient(AzureConfig{
		Account: "acct", Container: "warehouse", Endpoint: server.URL,
		Auth: AzureAuthSAS, SASToken: "sv=2021-08-06&sig=abc",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.putBlock(context.Background(), "f.dat", azureBlockID(0), []byte("x")); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"comp=block", "blockid=", "sv=2021-08-06", "sig=abc"} {
		if !strings.Contains(gotQuery, want) {
			t.Fatalf("query %q missing %q", gotQuery, want)
		}
	}
}

func TestAzureOAuthFetchesCachesAndRefreshes(t *testing.T) {
	var tokenRequests int32
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&tokenRequests, 1)
		fmt.Fprintf(w, `{"access_token":"token-%d","expires_in":3600}`, n) // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
	}))
	defer tokenServer.Close()

	var gotAuth string
	blobServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusCreated)
	}))
	defer blobServer.Close()

	client, err := NewAzureClient(AzureConfig{
		Account: "acct", Container: "warehouse", Endpoint: blobServer.URL,
		Auth: AzureAuthOAuth, TenantID: "t", ClientID: "c", ClientSecret: "s",
		TokenEndpoint: tokenServer.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := client.Put(ctx, "f.dat", []byte("x"), ""); err != nil {
			t.Fatal(err)
		}
	}
	if gotAuth != "Bearer token-1" {
		t.Fatalf("Authorization = %q, want Bearer token-1", gotAuth)
	}
	if got := atomic.LoadInt32(&tokenRequests); got != 1 {
		t.Fatalf("token fetched %d times across 3 requests, want 1 (not cached)", got)
	}

	// Expire it and confirm the next request renews rather than reusing.
	client.tokenMu.Lock()
	client.tokenExpiry = time.Now().Add(-time.Second)
	client.tokenMu.Unlock()
	if err := client.Put(ctx, "f.dat", []byte("x"), ""); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer token-2" {
		t.Fatalf("Authorization after expiry = %q, want Bearer token-2", gotAuth)
	}
}

// A refused service principal must fail as a credential error, not as an
// unauthenticated request that the service answers with 401 — those are
// different problems for whoever is paged.
func TestAzureOAuthFailurePropagates(t *testing.T) {
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		fmt.Fprint(w, `{"error":"invalid_client","error_description":"secret expired"}`)
	}))
	defer tokenServer.Close()

	blobServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("blob endpoint must not be called when the token request fails")
	}))
	defer blobServer.Close()

	client, err := NewAzureClient(AzureConfig{
		Account: "acct", Container: "warehouse", Endpoint: blobServer.URL,
		Auth: AzureAuthOAuth, TenantID: "t", ClientID: "c", ClientSecret: "s",
		TokenEndpoint: tokenServer.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = client.Put(context.Background(), "f.dat", []byte("x"), "")
	if err == nil {
		t.Fatal("expected an error when the token request is refused")
	}
	if !strings.Contains(err.Error(), "invalid_client") ||
		!strings.Contains(err.Error(), "secret expired") {
		t.Fatalf("error should name the token failure, got: %v", err)
	}
}

func TestAzureAuthConfigValidation(t *testing.T) {
	cases := []struct {
		name string
		cfg  AzureConfig
		want string
	}{
		{"no account", AzureConfig{Container: "c", Auth: AzureAuthSAS, SASToken: "s"}, "account is required"},
		{"no container", AzureConfig{Account: "a", Auth: AzureAuthSAS, SASToken: "s"}, "container is required"},
		{"unknown auth", AzureConfig{Account: "a", Container: "c", Auth: "kerberos"}, "must be sharedKey, sas or oauth"},
		{"sharedKey no key", AzureConfig{Account: "a", Container: "c", Auth: AzureAuthSharedKey}, "requires an account key"},
		{"sharedKey bad base64", AzureConfig{Account: "a", Container: "c", Auth: AzureAuthSharedKey, AccountKey: "not!base64"}, "not valid base64"},
		{"sas no token", AzureConfig{Account: "a", Container: "c", Auth: AzureAuthSAS}, "requires a token"},
		{"oauth incomplete", AzureConfig{Account: "a", Container: "c", Auth: AzureAuthOAuth, TenantID: "t"}, "requires tenantId, clientId and clientSecret"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewAzureClient(tc.cfg)
			if err == nil {
				t.Fatalf("expected an error for %s", tc.name)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
}

// ── unit tests: retry ─────────────────────────────────────────────────────

func TestAzureRetriesServerBusyButNotForbidden(t *testing.T) {
	t.Run("503 ServerBusy is retried", func(t *testing.T) {
		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if atomic.AddInt32(&attempts, 1) < 3 {
				w.Header().Set("x-ms-error-code", "ServerBusy")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusCreated)
		}))
		defer server.Close()

		client := sharedKeyClient(t, server.URL)
		client.cfg.RetryBase = time.Millisecond
		if err := client.Put(context.Background(), "f.dat", []byte("payload"), ""); err != nil {
			t.Fatalf("expected success after retries: %v", err)
		}
		if got := atomic.LoadInt32(&attempts); got != 3 {
			t.Fatalf("attempts = %d, want 3", got)
		}
	})

	t.Run("403 is not retried", func(t *testing.T) {
		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&attempts, 1)
			w.Header().Set("x-ms-error-code", "AuthenticationFailed")
			w.WriteHeader(http.StatusForbidden)
		}))
		defer server.Close()

		client := sharedKeyClient(t, server.URL)
		client.cfg.RetryBase = time.Millisecond
		err := client.Put(context.Background(), "f.dat", []byte("payload"), "")
		if err == nil {
			t.Fatal("expected a 403 to fail")
		}
		if got := atomic.LoadInt32(&attempts); got != 1 {
			t.Fatalf("403 retried %d times; a permissions error must not be multiplied", got)
		}
		if !strings.Contains(err.Error(), "AuthenticationFailed") {
			t.Fatalf("error should carry the x-ms-error-code, got: %v", err)
		}
	})
}

// A retried request must re-send the same bytes; a consumed body would upload
// an empty block and report success.
func TestAzureRetryResendsBody(t *testing.T) {
	var bodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		if len(bodies) < 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	client := sharedKeyClient(t, server.URL)
	client.cfg.RetryBase = time.Millisecond
	if err := client.Put(context.Background(), "f.dat", []byte("the payload"), ""); err != nil {
		t.Fatal(err)
	}
	if len(bodies) != 2 || bodies[0] != "the payload" || bodies[1] != "the payload" {
		t.Fatalf("retry did not resend the body: %q", bodies)
	}
}

// ── unit test: block commit ───────────────────────────────────────────────

// The commit must list every staged block, in order. A short or reordered list
// silently produces a truncated or scrambled blob that reads back as valid.
func TestAzureBlockListCommitsEveryBlockInOrder(t *testing.T) {
	var staged []string
	var committed []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("comp") {
		case "block":
			staged = append(staged, r.URL.Query().Get("blockid"))
		case "blocklist":
			body, _ := io.ReadAll(r.Body)
			var list azureBlockList
			if err := xml.Unmarshal(body, &list); err != nil {
				t.Errorf("block list is not valid XML: %v", err)
			}
			committed = list.Latest
		}
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	client := sharedKeyClient(t, server.URL)
	payload := bytes.Repeat([]byte("a"), PartSize*2+1024)
	result, err := client.PutStream(context.Background(), "big.dat", bytes.NewReader(payload), "")
	if err != nil {
		t.Fatal(err)
	}
	if result.Bytes != int64(len(payload)) {
		t.Fatalf("reported %d bytes, want %d", result.Bytes, len(payload))
	}
	if len(staged) != 3 {
		t.Fatalf("staged %d blocks, want 3", len(staged))
	}
	if len(committed) != len(staged) {
		t.Fatalf("committed %d blocks but staged %d", len(committed), len(staged))
	}
	for i := range staged {
		if committed[i] != staged[i] {
			t.Fatalf("block %d: committed %q, staged %q", i, committed[i], staged[i])
		}
	}
}

// ── integration: real Azure Blob semantics via Azurite ────────────────────

func TestAzureAgainstAzurite(t *testing.T) {
	client := azuriteClient(t, "artio-adls-test")
	ctx := context.Background()

	t.Run("small blob round-trips", func(t *testing.T) {
		payload := []byte("hello from artio")
		if err := client.Put(ctx, "small/hello.txt", payload, "text/plain"); err != nil {
			t.Fatal(err)
		}
		got, err := client.Get(ctx, "small/hello.txt")
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("read back %q, want %q", got, payload)
		}
	})

	t.Run("exists and length", func(t *testing.T) {
		present, err := client.Exists(ctx, "small/hello.txt")
		if err != nil || !present {
			t.Fatalf("Exists = %v, %v; want true, nil", present, err)
		}
		length, err := client.Length(ctx, "small/hello.txt")
		if err != nil {
			t.Fatal(err)
		}
		if length != 16 {
			t.Fatalf("Length = %d, want 16", length)
		}
		absent, err := client.Exists(ctx, "small/nope.txt")
		if err != nil || absent {
			t.Fatalf("Exists on a missing blob = %v, %v; want false, nil", absent, err)
		}
	})

	// The property the whole streaming path exists for: a blob larger than one
	// block must come back byte-identical.
	t.Run("multi-block blob is byte-identical", func(t *testing.T) {
		size := PartSize*2 + 7919
		payload := make([]byte, size)
		source := rand.New(rand.NewSource(42))
		source.Read(payload)

		result, err := client.PutStream(ctx, "big/blob.dat", bytes.NewReader(payload), "")
		if err != nil {
			t.Fatal(err)
		}
		if result.Bytes != int64(size) {
			t.Fatalf("uploaded %d bytes, want %d", result.Bytes, size)
		}
		want := sha256.Sum256(payload)
		if result.SHA256 != hex.EncodeToString(want[:]) {
			t.Fatalf("streaming digest %s does not match the source", result.SHA256)
		}
		got, err := client.Get(ctx, "big/blob.dat")
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("stored blob differs from the source (%d bytes read, %d written)",
				len(got), size)
		}
		length, err := client.Length(ctx, "big/blob.dat")
		if err != nil || length != int64(size) {
			t.Fatalf("Length = %d, %v; want %d", length, err, size)
		}
	})

	// Keys with spaces and Unicode exercise the split between the escaped URL
	// and the decoded canonical resource — get that wrong and the signature is
	// rejected for exactly the paths a Hive warehouse produces.
	t.Run("keys needing escapes", func(t *testing.T) {
		for _, key := range []string{
			"warehouse/db=sales/dt=2026-08-24/part 001.parquet",
			"warehouse/naïve/über.dat",
			"warehouse/a+b/c=d/e.dat",
		} {
			payload := []byte("body of " + key)
			if err := client.Put(ctx, key, payload, ""); err != nil {
				t.Fatalf("put %q: %v", key, err)
			}
			got, err := client.Get(ctx, key)
			if err != nil {
				t.Fatalf("get %q: %v", key, err)
			}
			if !bytes.Equal(got, payload) {
				t.Fatalf("key %q round-tripped wrong", key)
			}
		}
	})

	t.Run("delete removes, and a missing blob is success", func(t *testing.T) {
		if err := client.Delete(ctx, "small/hello.txt"); err != nil {
			t.Fatal(err)
		}
		present, err := client.Exists(ctx, "small/hello.txt")
		if err != nil || present {
			t.Fatalf("blob still present after delete: %v, %v", present, err)
		}
		// Replaying a DELETE for a file that was never copied must not fail
		// the batch.
		if err := client.Delete(ctx, "small/never-existed.txt"); err != nil {
			t.Fatalf("deleting an absent blob should succeed, got: %v", err)
		}
	})

	t.Run("Get of a missing blob is ErrNotFound", func(t *testing.T) {
		_, err := client.Get(ctx, "small/never-existed.txt")
		if err == nil || !strings.Contains(err.Error(), "not found") {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
	})
}

// ── helpers ───────────────────────────────────────────────────────────────

func sharedKeyClient(t *testing.T, endpoint string) *AzureClient {
	t.Helper()
	client, err := NewAzureClient(AzureConfig{
		Account: "acct", Container: "warehouse", Endpoint: endpoint,
		Auth: AzureAuthSharedKey, AccountKey: azuriteKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// azuriteClient connects to a running emulator, skipping the test when there
// is none. The signer is exercised against a real implementation of the
// protocol rather than against an expectation written from the same reading of
// the spec that produced the signer.
func azuriteClient(t *testing.T, container string) *AzureClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", azuriteAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("azurite not reachable at %s — run: docker run -d -p 10000:10000 "+
			"mcr.microsoft.com/azure-storage/azurite azurite-blob --blobHost 0.0.0.0", azuriteAddr)
	}
	conn.Close()

	client, err := NewAzureClient(AzureConfig{
		Account:   azuriteAccount,
		Container: container,
		// Azurite serves the account as the first path segment rather than as a
		// hostname label, which is exactly the shape blobURL has to tolerate.
		Endpoint:   "http://" + azuriteAddr + "/" + azuriteAccount,
		Auth:       AzureAuthSharedKey,
		AccountKey: azuriteKey,
		RetryBase:  10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateContainer(context.Background()); err != nil {
		t.Fatalf("create container: %v", err)
	}
	return client
}

func firstLines(s string, n int) string {
	parts := strings.SplitN(s, "\n", n+1)
	if len(parts) > n {
		parts = parts[:n]
	}
	return strings.Join(parts, "\n")
}

// ── atomic rename over the DFS endpoint ───────────────────────────────────
//
// Every test below drives a local double. No emulator implements the DFS
// endpoint, so unlike the Blob paths these assertions check this code against
// this reading of the protocol — which is exactly the weakness that let two
// signing bugs through until Azurite rejected them.
//
// That is why Rename declines rather than fails, and why the sink treats
// declining as "use the generic path". The behaviour that has to be right
// without a real service is the FALLBACK, and that is what these pin down.

// dfsDouble serves the DFS endpoint for one account, so the client's URL
// rewriting is exercised rather than bypassed.
func dfsDouble(t *testing.T, handler http.HandlerFunc) (*AzureClient, *httptest.Server) {
	t.Helper()
	server := httptest.NewServer(handler)
	client, err := NewAzureClient(AzureConfig{
		Account: "acct", Container: "warehouse",
		// A ".blob." label so a DFS host can be derived, but pointed at the
		// double by a custom transport.
		Endpoint:   "http://acct.blob.core.windows.net",
		Auth:       AzureAuthSharedKey,
		AccountKey: azuriteKey,
		RetryBase:  time.Millisecond,
		HTTPClient: &http.Client{Transport: redirectTo(server.URL)},
	})
	if err != nil {
		t.Fatal(err)
	}
	return client, server
}

// redirectTo sends every request to the test server while leaving the request's
// own URL — and therefore its signature — untouched.
type redirectTransport struct{ host string }

func redirectTo(serverURL string) http.RoundTripper {
	parsed, _ := url.Parse(serverURL)
	return redirectTransport{host: parsed.Host}
}

func (r redirectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Scheme = "http"
	clone.URL.Host = r.host
	return http.DefaultTransport.RoundTrip(clone)
}

func TestAzureRenameUsesTheDFSEndpoint(t *testing.T) {
	var gotHost, gotPath, gotSource, gotMethod string
	client, server := dfsDouble(t, func(w http.ResponseWriter, r *http.Request) {
		gotHost = r.Host
		gotPath = r.URL.EscapedPath()
		gotSource = r.Header.Get("x-ms-rename-source")
		gotMethod = r.Method
		w.WriteHeader(http.StatusCreated)
	})
	defer server.Close()

	renamed, err := client.Rename(context.Background(),
		"p/warehouse/db=sales/old dir", "p/warehouse/db=sales/new dir")
	if err != nil {
		t.Fatal(err)
	}
	if !renamed {
		t.Fatal("a 201 must be reported as renamed")
	}
	if gotMethod != http.MethodPut {
		t.Errorf("method = %s, want PUT", gotMethod)
	}
	// The DFS host, not the blob host — same account, same data, two names.
	if gotHost != "acct.dfs.core.windows.net" {
		t.Errorf("host = %s, want acct.dfs.core.windows.net", gotHost)
	}
	if want := "/warehouse/p/warehouse/db%3Dsales/new%20dir"; gotPath != want {
		t.Errorf("path = %s, want %s", gotPath, want)
	}
	// The source is a filesystem-relative path in a header. Being a header
	// rather than a body is why the rename is atomic: the service re-parents
	// the directory entry instead of walking it.
	if want := "/warehouse/p/warehouse/db%3Dsales/old%20dir"; gotSource != want {
		t.Errorf("x-ms-rename-source = %s, want %s", gotSource, want)
	}
}

// A source that was never copied here is not a failure: the generic path reads
// the destination from the primary and gets it right.
func TestAzureRenameDeclinesOnMissingSource(t *testing.T) {
	var calls int32
	client, server := dfsDouble(t, func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusNotFound)
	})
	defer server.Close()

	renamed, err := client.Rename(context.Background(), "a", "b")
	if err != nil || renamed {
		t.Fatalf("Rename = %v, %v; want false, nil", renamed, err)
	}
	// A 404 is about this path, not the account, so it must NOT latch.
	if _, err := client.Rename(context.Background(), "c", "d"); err != nil {
		t.Fatal(err)
	}
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("made %d requests, want 2 — a missing source must not disable the feature", got)
	}
}

// A non-hierarchical account, or a credential the DFS endpoint will not honour,
// never starts working. Asking once per rename forever is the bug this avoids.
func TestAzureRenameLatchesOffWhenUnsupported(t *testing.T) {
	for _, status := range []int{
		http.StatusBadRequest, http.StatusConflict,
		http.StatusForbidden, http.StatusNotImplemented,
	} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls int32
			client, server := dfsDouble(t, func(w http.ResponseWriter, r *http.Request) {
				atomic.AddInt32(&calls, 1)
				w.Header().Set("x-ms-error-code", "HierarchicalNamespaceNotEnabled")
				w.WriteHeader(status)
			})
			defer server.Close()

			for i := 0; i < 4; i++ {
				renamed, err := client.Rename(context.Background(), "a", "b")
				if err != nil || renamed {
					t.Fatalf("Rename = %v, %v; want false, nil", renamed, err)
				}
			}
			if got := atomic.LoadInt32(&calls); got != 1 {
				t.Fatalf("made %d requests across 4 renames, want 1 (latched)", got)
			}
		})
	}
}

// An endpoint with no ".blob." label — an emulator, a custom host — has no DFS
// equivalent to derive, so nothing should go on the wire at all.
func TestAzureRenameDeclinesWithoutADerivableDFSHost(t *testing.T) {
	var calls int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&calls, 1)
		w.WriteHeader(http.StatusCreated)
	}))
	defer server.Close()

	client, err := NewAzureClient(AzureConfig{
		Account: "devstoreaccount1", Container: "warehouse",
		Endpoint:   server.URL + "/devstoreaccount1",
		Auth:       AzureAuthSharedKey,
		AccountKey: azuriteKey,
	})
	if err != nil {
		t.Fatal(err)
	}
	renamed, err := client.Rename(context.Background(), "a", "b")
	if err != nil || renamed {
		t.Fatalf("Rename = %v, %v; want false, nil", renamed, err)
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("made %d requests against an endpoint with no DFS host, want 0", got)
	}
}

// An unrecognised failure is a real one and must surface, or a store left in an
// unexpected state gets papered over by a fallback that assumes otherwise.
func TestAzureRenameSurfacesUnexpectedFailures(t *testing.T) {
	client, server := dfsDouble(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("x-ms-error-code", "SomethingElse")
		w.WriteHeader(http.StatusUnauthorized)
	})
	defer server.Close()

	if _, err := client.Rename(context.Background(), "a", "b"); err == nil {
		t.Fatal("an unrecognised status must surface as an error")
	}
}

// The DFS request is signed like any other: the account name plus this
// request's encoded path. Its shape is checked here because no emulator will.
func TestAzureRenameSignsTheDFSPath(t *testing.T) {
	var gotAuth string
	client, server := dfsDouble(t, func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusCreated)
	})
	defer server.Close()

	if _, err := client.Rename(context.Background(), "a.dat", "b.dat"); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(gotAuth, "SharedKey acct:") {
		t.Fatalf("Authorization = %q, want a SharedKey signature", gotAuth)
	}
	if got := client.canonicalResource("/warehouse/b.dat", ""); got != "/acct/warehouse/b.dat" {
		t.Fatalf("canonical resource = %q", got)
	}
}
