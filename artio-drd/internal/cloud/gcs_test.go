package cloud

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"hash/crc32"
	"io"

	mathrand "math/rand" // nosemgrep: go.lang.security.audit.crypto.math_random.math-random-used -- test only; random names for emulator buckets and containers, not secrets
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const fakeGCSAddr = "127.0.0.1:4443"

// ── unit tests: naming and integrity ──────────────────────────────────────

// In the JSON API an object name is a single path segment, so "/" must be
// encoded. Leaving it raw addresses a different resource entirely — the classic
// way a GCS client appears to work until the first nested key.
func TestGCSObjectNameIsFullyEscaped(t *testing.T) {
	client := gcsClient(t, "https://storage.googleapis.com", "warehouse")

	got := client.objectURL("db=sales/dt=2026-08-24/part 001.parquet")
	want := "https://storage.googleapis.com/storage/v1/b/warehouse/o/" +
		"db%3Dsales%2Fdt%3D2026-08-24%2Fpart%20001.parquet"
	if got != want {
		t.Fatalf("object URL\n got: %s\nwant: %s", got, want)
	}
	if strings.Contains(strings.TrimPrefix(got, "https://storage.googleapis.com/storage/v1/b/warehouse/o/"), "/") {
		t.Fatal("the object name still contains a raw slash")
	}
}

func TestGCSUploadURLEscapesTheName(t *testing.T) {
	client := gcsClient(t, "https://storage.googleapis.com", "warehouse")
	got := client.uploadURL("a/b.dat", "media")
	want := "https://storage.googleapis.com/upload/storage/v1/b/warehouse/o?" +
		"uploadType=media&name=a%2Fb.dat"
	if got != want {
		t.Fatalf("upload URL\n got: %s\nwant: %s", got, want)
	}
}

// GCS uses CRC32C (Castagnoli), not the IEEE CRC32 that crc32.ChecksumIEEE
// computes. They are different functions over the same bytes, so using the
// wrong one produces a checksum the service rejects — or worse, one it ignores.
func TestGCSChecksumIsCastagnoliNotIEEE(t *testing.T) {
	payload := []byte("The quick brown fox jumps over the lazy dog")

	castagnoli := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
	if got := gcsCRC32C(payload); got != gcsEncodeCRC(castagnoli) {
		t.Fatalf("checksum = %s, want the Castagnoli value %s", got, gcsEncodeCRC(castagnoli))
	}
	if gcsEncodeCRC(crc32.ChecksumIEEE(payload)) == gcsCRC32C(payload) {
		t.Fatal("Castagnoli and IEEE agree on this input; the test proves nothing")
	}
	// Big-endian, base64 — the encoding GCS uses on the wire.
	if got := gcsEncodeCRC(0x01020304); got != base64.StdEncoding.EncodeToString([]byte{1, 2, 3, 4}) {
		t.Fatalf("CRC encoding = %s, want big-endian base64", got)
	}
}

// ── unit tests: credentials ───────────────────────────────────────────────

func TestGCSServiceAccountSignsAValidAssertion(t *testing.T) {
	key, keyJSON := testServiceAccount(t)

	var gotAssertion, gotGrant string
	var tokenRequests int32
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotAssertion = r.Form.Get("assertion")
		gotGrant = r.Form.Get("grant_type")
		n := atomic.AddInt32(&tokenRequests, 1)
		fmt.Fprintf(w, `{"access_token":"tok-%d","expires_in":3600}`, n) // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
	}))
	defer tokenServer.Close()

	var gotAuth string
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		fmt.Fprint(w, `{"name":"f.dat","size":"1"}`)
	}))
	defer storage.Close()

	client, err := NewGCSClient(GCSConfig{
		Bucket: "warehouse", Endpoint: storage.URL,
		Auth: GCSAuthServiceAccount, ServiceAccountJSON: keyJSON,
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

	if gotGrant != "urn:ietf:params:oauth:grant-type:jwt-bearer" {
		t.Fatalf("grant_type = %q", gotGrant)
	}
	if gotAuth != "Bearer tok-1" {
		t.Fatalf("Authorization = %q, want Bearer tok-1", gotAuth)
	}
	if got := atomic.LoadInt32(&tokenRequests); got != 1 {
		t.Fatalf("token fetched %d times across 3 requests, want 1 (not cached)", got)
	}

	// The assertion must actually verify under the account's public key, with
	// the claims Google requires. A malformed JWT is accepted by a permissive
	// test double and rejected by Google.
	verifyAssertion(t, key, gotAssertion, tokenServer.URL)

	client.tokenMu.Lock()
	client.tokenExpiry = time.Now().Add(-time.Second)
	client.tokenMu.Unlock()
	if err := client.Put(ctx, "f.dat", []byte("x"), ""); err != nil {
		t.Fatal(err)
	}
	if gotAuth != "Bearer tok-2" {
		t.Fatalf("Authorization after expiry = %q, want a renewed token", gotAuth)
	}
}

func verifyAssertion(t *testing.T, key *rsa.PrivateKey, assertion, audience string) {
	t.Helper()
	parts := strings.Split(assertion, ".")
	if len(parts) != 3 {
		t.Fatalf("assertion has %d parts, want 3", len(parts))
	}
	signature, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Fatalf("signature is not base64url: %v", err)
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(&key.PublicKey, crypto.SHA256, sum[:], signature); err != nil {
		t.Fatalf("assertion signature does not verify: %v", err)
	}

	header, _ := base64.RawURLEncoding.DecodeString(parts[0])
	if !strings.Contains(string(header), `"RS256"`) {
		t.Fatalf("assertion header = %s, want alg RS256", header)
	}

	rawClaims, _ := base64.RawURLEncoding.DecodeString(parts[1])
	var claims map[string]any
	if err := json.Unmarshal(rawClaims, &claims); err != nil {
		t.Fatalf("claims are not JSON: %v", err)
	}
	if claims["iss"] != "artio-dr@test.iam.gserviceaccount.com" {
		t.Errorf("iss = %v", claims["iss"])
	}
	if claims["aud"] != audience {
		t.Errorf("aud = %v, want the token endpoint %s", claims["aud"], audience)
	}
	// Scope must be the object-level one: a DR writer holding a
	// cloud-platform token could administer the project.
	if claims["scope"] != gcsScope {
		t.Errorf("scope = %v, want %s", claims["scope"], gcsScope)
	}
	if claims["exp"] == nil || claims["iat"] == nil {
		t.Error("assertion is missing iat/exp")
	}
}

// Workload identity is the deployment with no key material anywhere, so the
// metadata path has to work — including the header that makes the request
// un-forgeable by a confused deputy.
func TestGCSMetadataTokenSendsFlavorHeader(t *testing.T) {
	var gotFlavor string
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotFlavor = r.Header.Get("Metadata-Flavor")
		fmt.Fprint(w, `{"access_token":"wi-token","expires_in":3600}`)
	}))
	defer metadata.Close()

	var gotAuth string
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		fmt.Fprint(w, `{}`)
	}))
	defer storage.Close()

	client, err := NewGCSClient(GCSConfig{
		Bucket: "warehouse", Endpoint: storage.URL,
		Auth: GCSAuthMetadata, MetadataEndpoint: metadata.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Put(context.Background(), "f.dat", []byte("x"), ""); err != nil {
		t.Fatal(err)
	}
	if gotFlavor != "Google" {
		t.Fatalf("Metadata-Flavor = %q, want Google — the server rejects the request without it", gotFlavor)
	}
	if gotAuth != "Bearer wi-token" {
		t.Fatalf("Authorization = %q", gotAuth)
	}
}

// A refused credential must fail as a credential error rather than as an
// unauthenticated request the service answers with 401.
func TestGCSTokenFailurePropagates(t *testing.T) {
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"error":"invalid_grant","error_description":"key revoked"}`)
	}))
	defer tokenServer.Close()

	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("storage must not be called when the token request fails")
	}))
	defer storage.Close()

	_, keyJSON := testServiceAccount(t)
	client, err := NewGCSClient(GCSConfig{
		Bucket: "warehouse", Endpoint: storage.URL,
		Auth: GCSAuthServiceAccount, ServiceAccountJSON: keyJSON,
		TokenEndpoint: tokenServer.URL,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = client.Put(context.Background(), "f.dat", []byte("x"), "")
	if err == nil {
		t.Fatal("expected a failure when the token request is refused")
	}
	if !strings.Contains(err.Error(), "invalid_grant") ||
		!strings.Contains(err.Error(), "key revoked") {
		t.Fatalf("error should name the credential failure, got: %v", err)
	}
}

func TestGCSAuthConfigValidation(t *testing.T) {
	_, keyJSON := testServiceAccount(t)
	cases := []struct {
		name string
		cfg  GCSConfig
		want string
	}{
		{"no bucket", GCSConfig{Auth: GCSAuthNone}, "bucket is required"},
		{"unknown auth", GCSConfig{Bucket: "b", Auth: "hmac"}, "must be serviceAccount, metadata or none"},
		{"service account without key", GCSConfig{Bucket: "b", Auth: GCSAuthServiceAccount}, "requires the key JSON"},
		{"key is not JSON", GCSConfig{Bucket: "b", Auth: GCSAuthServiceAccount,
			ServiceAccountJSON: []byte("not json")}, "not valid JSON"},
		{"key missing fields", GCSConfig{Bucket: "b", Auth: GCSAuthServiceAccount,
			ServiceAccountJSON: []byte(`{"client_email":"a@b"}`)}, "client_email and private_key"},
		{"private key not PEM", GCSConfig{Bucket: "b", Auth: GCSAuthServiceAccount,
			ServiceAccountJSON: []byte(`{"client_email":"a@b","private_key":"xxx"}`)}, "is not PEM"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewGCSClient(tc.cfg); err == nil {
				t.Fatalf("expected %s to be rejected", tc.name)
			} else if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not mention %q", err, tc.want)
			}
		})
	}
	// The valid case must be accepted, or the table above proves nothing.
	if _, err := NewGCSClient(GCSConfig{Bucket: "b", Auth: GCSAuthServiceAccount,
		ServiceAccountJSON: keyJSON}); err != nil {
		t.Fatalf("a well-formed service account key was rejected: %v", err)
	}
}

// ── unit tests: resumable protocol ────────────────────────────────────────

// The resumable protocol is stateful and easy to get subtly wrong: chunks must
// arrive at the right offsets, intermediate chunks are answered 308, and only
// the final chunk carries the total length that commits the object.
func TestGCSResumableSendsCorrectContentRanges(t *testing.T) {
	var ranges []string
	var received []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.Header().Set("Location", "http://"+r.Host+"/session/1")
			fmt.Fprint(w, `{}`)
			return
		}
		ranges = append(ranges, r.Header.Get("Content-Range"))
		body, _ := io.ReadAll(r.Body)
		received = append(received, body...)
		if strings.HasSuffix(r.Header.Get("Content-Range"), "/*") {
			w.WriteHeader(308)
			return
		}
		sum := crc32.Checksum(received, gcsCRCTable)
		fmt.Fprintf(w, `{"name":"big.dat","size":"%d","crc32c":"%s"}`, // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
			len(received), gcsEncodeCRC(sum))
	}))
	defer server.Close()

	client := gcsClient(t, server.URL, "warehouse")
	payload := bytes.Repeat([]byte("z"), gcsChunkSize*2+1024)
	result, err := client.PutStream(context.Background(), "big.dat", bytes.NewReader(payload), "")
	if err != nil {
		t.Fatal(err)
	}
	if result.Bytes != int64(len(payload)) {
		t.Fatalf("reported %d bytes, want %d", result.Bytes, len(payload))
	}
	if !bytes.Equal(received, payload) {
		t.Fatalf("server received %d bytes, sent %d", len(received), len(payload))
	}

	want := []string{
		fmt.Sprintf("bytes 0-%d/*", gcsChunkSize-1),
		fmt.Sprintf("bytes %d-%d/*", gcsChunkSize, gcsChunkSize*2-1),
		fmt.Sprintf("bytes %d-%d/%d", gcsChunkSize*2, len(payload)-1, len(payload)),
	}
	if len(ranges) != len(want) {
		t.Fatalf("sent %d chunks (%v), want %d", len(ranges), ranges, len(want))
	}
	for i := range want {
		if ranges[i] != want[i] {
			t.Errorf("chunk %d Content-Range = %q, want %q", i, ranges[i], want[i])
		}
	}
}

// If the stored object's checksum disagrees with what was sent, the copy has to
// fail — a DR mirror that journals a corrupt object as good is worse than one
// that errors.
func TestGCSResumableRejectsChecksumMismatch(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			w.Header().Set("Location", "http://"+r.Host+"/session/1")
			fmt.Fprint(w, `{}`)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		if strings.HasSuffix(r.Header.Get("Content-Range"), "/*") {
			w.WriteHeader(308)
			return
		}
		fmt.Fprint(w, `{"name":"big.dat","crc32c":"AAAAAA=="}`)
	}))
	defer server.Close()

	client := gcsClient(t, server.URL, "warehouse")
	payload := bytes.Repeat([]byte("q"), gcsChunkSize+16)
	_, err := client.PutStream(context.Background(), "big.dat", bytes.NewReader(payload), "")
	if err == nil {
		t.Fatal("a checksum mismatch must fail the copy")
	}
	if !strings.Contains(err.Error(), "corrupt") {
		t.Fatalf("error should say the object is corrupt, got: %v", err)
	}
}

// ── unit tests: retry ─────────────────────────────────────────────────────

func TestGCSRetriesServerErrorsButNotForbidden(t *testing.T) {
	t.Run("503 is retried", func(t *testing.T) {
		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if atomic.AddInt32(&attempts, 1) < 3 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			fmt.Fprint(w, `{}`)
		}))
		defer server.Close()

		client := gcsClient(t, server.URL, "warehouse")
		client.cfg.RetryBase = time.Millisecond
		if err := client.Put(context.Background(), "f.dat", []byte("x"), ""); err != nil {
			t.Fatalf("expected success after retries: %v", err)
		}
		if got := atomic.LoadInt32(&attempts); got != 3 {
			t.Fatalf("attempts = %d, want 3", got)
		}
	})

	t.Run("403 is not retried and reports the reason", func(t *testing.T) {
		var attempts int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt32(&attempts, 1)
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"error":{"code":403,"message":"does not have storage.objects.create access"}}`)
		}))
		defer server.Close()

		client := gcsClient(t, server.URL, "warehouse")
		client.cfg.RetryBase = time.Millisecond
		err := client.Put(context.Background(), "f.dat", []byte("x"), "")
		if err == nil {
			t.Fatal("expected a 403 to fail")
		}
		if got := atomic.LoadInt32(&attempts); got != 1 {
			t.Fatalf("403 retried %d times; a permissions error must not be multiplied", got)
		}
		if !strings.Contains(err.Error(), "storage.objects.create") {
			t.Fatalf("error should carry the API's message, got: %v", err)
		}
	})
}

// ── integration: real GCS semantics via fake-gcs-server ───────────────────

func TestGCSAgainstEmulator(t *testing.T) {
	client := emulatorClient(t, "artio-gcs-test")
	ctx := context.Background()

	t.Run("small object round-trips", func(t *testing.T) {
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
			t.Fatalf("Exists on a missing object = %v, %v; want false, nil", absent, err)
		}
	})

	// The property the resumable path exists for.
	t.Run("resumable upload is byte-identical", func(t *testing.T) {
		size := gcsChunkSize*2 + 7919
		payload := make([]byte, size)
		mathrand.New(mathrand.NewSource(11)).Read(payload)

		result, err := client.PutStream(ctx, "big/blob.dat", bytes.NewReader(payload), "")
		if err != nil {
			t.Fatal(err)
		}
		if result.Bytes != int64(size) {
			t.Fatalf("uploaded %d bytes, want %d", result.Bytes, size)
		}
		want := sha256.Sum256(payload)
		if result.SHA256 != fmt.Sprintf("%x", want) {
			t.Fatalf("streaming digest does not match the source")
		}
		got, err := client.Get(ctx, "big/blob.dat")
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("stored object differs from source: %d bytes back, %d written", len(got), size)
		}
		length, err := client.Length(ctx, "big/blob.dat")
		if err != nil || length != int64(size) {
			t.Fatalf("Length = %d, %v; want %d", length, err, size)
		}
	})

	// The escaping split is where a GCS client most often breaks, and these are
	// exactly the names a Hive warehouse produces.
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
			if _, err := client.Length(ctx, key); err != nil {
				t.Fatalf("length %q: %v", key, err)
			}
		}
	})

	t.Run("delete removes, and a missing object is success", func(t *testing.T) {
		if err := client.Delete(ctx, "small/hello.txt"); err != nil {
			t.Fatal(err)
		}
		present, err := client.Exists(ctx, "small/hello.txt")
		if err != nil || present {
			t.Fatalf("object still present after delete: %v, %v", present, err)
		}
		if err := client.Delete(ctx, "small/never-existed.txt"); err != nil {
			t.Fatalf("deleting an absent object should succeed, got: %v", err)
		}
	})

	t.Run("Get of a missing object is ErrNotFound", func(t *testing.T) {
		if _, err := client.Get(ctx, "small/never-existed.txt"); err == nil ||
			!strings.Contains(err.Error(), "not found") {
			t.Fatalf("want ErrNotFound, got %v", err)
		}
	})
}

// ── helpers ───────────────────────────────────────────────────────────────

func gcsClient(t *testing.T, endpoint, bucket string) *GCSClient {
	t.Helper()
	client, err := NewGCSClient(GCSConfig{
		Bucket: bucket, Endpoint: endpoint, Auth: GCSAuthNone,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// emulatorClient connects to fake-gcs-server, skipping when there is none.
func emulatorClient(t *testing.T, bucket string) *GCSClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", fakeGCSAddr, 500*time.Millisecond)
	if err != nil {
		t.Skipf("fake-gcs-server not reachable at %s — run: docker run -d -p 4443:4443 "+
			"fsouza/fake-gcs-server -scheme http -host 0.0.0.0 -port 4443 "+
			"-public-host %s", fakeGCSAddr, fakeGCSAddr)
	}
	conn.Close()

	client, err := NewGCSClient(GCSConfig{
		Bucket:    bucket,
		Endpoint:  "http://" + fakeGCSAddr,
		Auth:      GCSAuthNone,
		RetryBase: 10 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CreateBucket(context.Background(), "artio-test"); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	return client
}

// testServiceAccount builds a real RSA key and a key file around it, so the
// signing path is exercised end to end rather than stubbed.
func testServiceAccount(t *testing.T) (*rsa.PrivateKey, []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_rsa_key.use-of-weak-rsa-key -- test only; a throwaway key for a fake service-account signer
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	pemKey := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	keyJSON, err := json.Marshal(map[string]string{
		"type":         "service_account",
		"client_email": "artio-dr@test.iam.gserviceaccount.com",
		"private_key":  string(pemKey),
	})
	if err != nil {
		t.Fatal(err)
	}
	return key, keyJSON
}
