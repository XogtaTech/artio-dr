package cloud

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// S3 proper refuses a Content-MD5 the signature does not cover; the uploads
// add the header after the request is built, so signing must wait for send.
func TestS3SignsContentMD5(t *testing.T) {
	var auth, md5 string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, md5 = r.Header.Get("Authorization"), r.Header.Get("Content-MD5")
		w.Header().Set("ETag", `"x"`)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	c, err := NewS3Client(S3Config{Endpoint: srv.URL, Region: "us-east-1", Bucket: "b", PathStyle: true,
		AccessKeyID: "k", SecretAccessKey: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.PutStream(context.Background(), "k", strings.NewReader("hello"), ""); err != nil {
		t.Fatal(err)
	}
	if md5 == "" {
		t.Fatal("upload sent no Content-MD5")
	}
	if !strings.Contains(auth, "SignedHeaders=content-md5;host;") {
		t.Fatalf("Content-MD5 not signed: %s", auth)
	}
}
