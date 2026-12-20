package cloud

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// An S3-shaped double that answers every write with the ETag a real store
// would give the bytes it received, or with one the test corrupts.
type etagDouble struct {
	server *httptest.Server
	// corruptPart, when non-zero, is the part (1-based) whose ETag is wrong;
	// -1 corrupts a single PUT, -2 the completed upload's ETag.
	corruptPart int
	kms         bool
	parts       [][md5.Size]byte
}

func newETagDouble(t *testing.T) *etagDouble {
	t.Helper()
	double := &etagDouble{}
	double.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if double.kms {
			w.Header().Set("x-amz-server-side-encryption", "aws:kms")
		}
		query := r.URL.Query()
		switch {
		case r.Method == http.MethodPost && query.Has("uploads"):
			fmt.Fprint(w, `<InitiateMultipartUploadResult><UploadId>u1</UploadId></InitiateMultipartUploadResult>`)
		case r.Method == http.MethodPut && query.Get("uploadId") != "":
			sum := md5.Sum(body) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test only; computes the Content-MD5 the object store API expects
			double.parts = append(double.parts, sum)
			etag := hex.EncodeToString(sum[:])
			if double.corruptPart == len(double.parts) {
				etag = strings.Repeat("0", 32)
			}
			w.Header().Set("ETag", `"`+etag+`"`)
		case r.Method == http.MethodPost && query.Get("uploadId") != "":
			etag := s3MultipartETag(double.parts)
			if double.corruptPart == -2 {
				etag = strings.Repeat("f", 32) + "-" + fmt.Sprint(len(double.parts))
			}
			fmt.Fprintf(w, `<CompleteMultipartUploadResult><ETag>"%s"</ETag></CompleteMultipartUploadResult>`, etag) // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
		case r.Method == http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		case r.Method == http.MethodPut:
			sum := md5.Sum(body) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test only; computes the Content-MD5 the object store API expects
			etag := hex.EncodeToString(sum[:])
			if double.corruptPart == -1 {
				etag = strings.Repeat("a", 32)
			}
			w.Header().Set("ETag", `"`+etag+`"`)
		}
	}))
	t.Cleanup(double.server.Close)
	return double
}

func (double *etagDouble) client(t *testing.T, skip bool) *S3Client {
	t.Helper()
	client, err := NewS3Client(S3Config{
		Endpoint: double.server.URL, Bucket: "b", AccessKeyID: "a", SecretAccessKey: "s",
		PathStyle: true, MaxAttempts: 1, SkipChecksumVerify: skip,
	})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func isMismatch(err error) bool {
	var mismatch *ChecksumMismatchError
	return errors.As(err, &mismatch)
}

func TestS3SinglePutETagIsComparedWithTheMD5Sent(t *testing.T) {
	small := []byte("hello, dr")

	double := newETagDouble(t)
	if _, err := double.client(t, false).PutStream(context.Background(), "k", bytes.NewReader(small), ""); err != nil {
		t.Fatalf("a matching ETag must pass: %v", err)
	}

	double.corruptPart = -1
	_, err := double.client(t, false).PutStream(context.Background(), "k", bytes.NewReader(small), "")
	if !isMismatch(err) {
		t.Fatalf("an ETag that is not the MD5 sent must fail the upload, got %v", err)
	}

	if _, err := double.client(t, true).PutStream(context.Background(), "k", bytes.NewReader(small), ""); err != nil {
		t.Fatalf("SkipChecksumVerify must turn the comparison off: %v", err)
	}
}

// Under SSE-KMS the ETag is not an MD5, so a difference means nothing and must
// not fail a correct upload.
func TestS3ETagIsNotComparedUnderKMS(t *testing.T) {
	double := newETagDouble(t)
	double.kms = true
	double.corruptPart = -1
	if _, err := double.client(t, false).PutStream(context.Background(), "k", bytes.NewReader([]byte("x")), ""); err != nil {
		t.Fatalf("an SSE-KMS ETag is not a digest and must not be compared: %v", err)
	}
}

func TestS3MultipartPartAndObjectETagsAreCompared(t *testing.T) {
	payload := bytes.Repeat([]byte("m"), PartSize+1024)

	double := newETagDouble(t)
	if _, err := double.client(t, false).PutStream(context.Background(), "big", bytes.NewReader(payload), ""); err != nil {
		t.Fatalf("matching part and object ETags must pass: %v", err)
	}
	if len(double.parts) != 2 {
		t.Fatalf("expected a two-part upload, got %d parts", len(double.parts))
	}

	double = newETagDouble(t)
	double.corruptPart = 2
	if _, err := double.client(t, false).PutStream(context.Background(), "big", bytes.NewReader(payload), ""); !isMismatch(err) {
		t.Fatalf("a part ETag that is not the part's MD5 must fail the upload, got %v", err)
	}

	double = newETagDouble(t)
	double.corruptPart = -2
	if _, err := double.client(t, false).PutStream(context.Background(), "big", bytes.NewReader(payload), ""); !isMismatch(err) {
		t.Fatalf("a completed ETag the parts do not imply must fail the upload, got %v", err)
	}
}

func TestS3MultipartETagMatchesTheDocumentedForm(t *testing.T) {
	a, b := md5.Sum([]byte("a")), md5.Sum([]byte("b")) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test only; computes the Content-MD5 the object store API expects
	joined := md5.Sum(append(a[:], b[:]...))           // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test only; computes the Content-MD5 the object store API expects
	if got, want := s3MultipartETag([][md5.Size]byte{a, b}), hex.EncodeToString(joined[:])+"-2"; got != want {
		t.Fatalf("multipart ETag %s, want %s", got, want)
	}
}

func TestGCSPutComparesTheStoredChecksums(t *testing.T) {
	body := []byte("gcs body")
	sum := md5.Sum(body) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test only; computes the Content-MD5 the object store API expects
	for _, tc := range []struct {
		name     string
		response string
		wantErr  bool
	}{
		{"both match", fmt.Sprintf(`{"name":"k","crc32c":"%s","md5Hash":"%s"}`, gcsCRC32C(body), base64.StdEncoding.EncodeToString(sum[:])), false},
		{"crc32c differs", `{"name":"k","crc32c":"AAAAAA=="}`, true},
		{"md5 differs", fmt.Sprintf(`{"name":"k","crc32c":"%s","md5Hash":"AAAAAAAAAAAAAAAAAAAAAA=="}`, gcsCRC32C(body)), true},
		{"no checksums reported", `{"name":"k"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				fmt.Fprint(w, tc.response) // nosemgrep: go.lang.security.audit.xss.no-fprintf-to-responsewriter.no-fprintf-to-responsewriter -- test only; a fake object-store server in httptest
			}))
			defer server.Close()
			_, err := gcsClient(t, server.URL, "b").PutStream(context.Background(), "k", bytes.NewReader(body), "")
			if tc.wantErr != isMismatch(err) {
				t.Fatalf("wantErr=%v, got %v", tc.wantErr, err)
			}
		})
	}
}

func TestAzurePutComparesTheReturnedContentMD5(t *testing.T) {
	body := []byte("azure body")
	sum := md5.Sum(body) // nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5 -- test only; computes the Content-MD5 the object store API expects
	for _, tc := range []struct {
		name     string
		returned string
		skip     bool
		wantErr  bool
	}{
		{"matches", base64.StdEncoding.EncodeToString(sum[:]), false, false},
		{"differs", "AAAAAAAAAAAAAAAAAAAAAA==", false, true},
		{"differs, verification off", "AAAAAAAAAAAAAAAAAAAAAA==", true, false},
		{"not returned", "", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if tc.returned != "" {
					w.Header().Set("Content-MD5", tc.returned)
				}
				w.WriteHeader(http.StatusCreated)
			}))
			defer server.Close()
			client, err := NewAzureClient(AzureConfig{
				Account: "acct", Container: "c", Endpoint: server.URL,
				Auth: AzureAuthSAS, SASToken: "sig=x", MaxAttempts: 1,
				SkipChecksumVerify: tc.skip,
			})
			if err != nil {
				t.Fatal(err)
			}
			_, err = client.PutStream(context.Background(), "k", bytes.NewReader(body), "")
			if tc.wantErr != isMismatch(err) {
				t.Fatalf("wantErr=%v, got %v", tc.wantErr, err)
			}
		})
	}
}
