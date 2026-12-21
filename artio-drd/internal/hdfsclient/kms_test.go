package hdfsclient

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

func TestKMSClientDecryptsNameNodeEDEK(t *testing.T) {
	wantKey := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost {
			t.Errorf("method %s, want POST", request.Method)
		}
		if request.URL.Path != "/kms/v1/keyversion/dr-key@7/_eek" {
			t.Errorf("path %q", request.URL.Path)
		}
		if request.URL.Query().Get("eek_op") != "decrypt" {
			t.Errorf("missing decrypt operation")
		}
		var payload map[string]string
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil {
			t.Fatal(err)
		}
		if payload["name"] != "dr-key" || payload["iv"] != base64.StdEncoding.EncodeToString([]byte("0123456789abcdef")) {
			t.Errorf("unexpected payload: %#v", payload)
		}
		writer.Header().Set("Content-Type", "application/json")
		json.NewEncoder(writer).Encode(map[string]string{"material": base64.RawURLEncoding.EncodeToString(wantKey)})
	}))
	defer server.Close()

	client, err := NewKMSClient(server.URL+"/kms", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	key, err := client.DecryptEDEK(hdfs.FileEncryptionInfo{
		KeyName:          "dr-key",
		KeyVersionName:   "dr-key@7",
		IV:               []byte("0123456789abcdef"),
		EncryptedDataKey: []byte("encrypted-key"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(key) != string(wantKey) {
		t.Fatalf("key %x, want %x", key, wantKey)
	}
}

func TestNewKMSClientRejectsCredentialURL(t *testing.T) {
	_, err := NewKMSClient("https://user:secret@kms.internal/kms", http.DefaultClient)
	if err == nil {
		t.Fatal("expected credential-bearing URL to be rejected")
	}
}

func TestKMSClientRejectsInvalidKeyLength(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		json.NewEncoder(writer).Encode(map[string]string{"material": base64.StdEncoding.EncodeToString([]byte("short"))})
	}))
	defer server.Close()

	client, err := NewKMSClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.DecryptEDEK(hdfs.FileEncryptionInfo{KeyName: "key", KeyVersionName: "key@1"})
	if err == nil {
		t.Fatal("expected invalid key length error")
	}
}

// A key version name is one path segment: a slash or dot-dot in it must not
// move the request to another KMS resource.
func TestKMSClientEscapesKeyVersionName(t *testing.T) {
	var gotPath string
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		gotPath = request.URL.EscapedPath()
		writer.Header().Set("Content-Type", "application/json")
		json.NewEncoder(writer).Encode(map[string]string{"material": base64.StdEncoding.EncodeToString(make([]byte, 16))})
	}))
	defer server.Close()

	client, err := NewKMSClient(server.URL+"/kms", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.DecryptEDEK(hdfs.FileEncryptionInfo{KeyName: "key", KeyVersionName: "key ver?#%@1", IV: make([]byte, 16), EncryptedDataKey: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	if want := "/kms/v1/keyversion/key%20ver%3F%23%25@1/_eek"; gotPath != want {
		t.Fatalf("path %q, want %q", gotPath, want)
	}
}

func TestKMSClientRejectsKeyVersionNameThatIsNotOneSegment(t *testing.T) {
	requests := 0
	server := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests++ }))
	defer server.Close()

	client, err := NewKMSClient(server.URL+"/kms", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{".", "..", "a/b", "../../keys/other", "/"} {
		_, err := client.DecryptEDEK(hdfs.FileEncryptionInfo{KeyName: "key", KeyVersionName: name, IV: make([]byte, 16), EncryptedDataKey: []byte("x")})
		if err == nil {
			t.Errorf("key version name %q was accepted", name)
		}
	}
	if requests != 0 {
		t.Fatalf("%d requests reached the KMS, want 0", requests)
	}
}

// The KMS answers with data encryption keys, so plain http would send them in
// clear. It is refused, except to loopback when the development switch is on.
func TestNewKMSClientRefusesPlainHTTP(t *testing.T) {
	linkpolicy.Reset()
	t.Setenv(linkpolicy.Env, "")
	for _, raw := range []string{"http://kms.internal:16000/kms", "http://10.0.0.5:16000/kms",
		"http://127.0.0.1:16000/kms", "http://localhost:16000/kms", "ftp://kms.internal/kms"} {
		if _, err := NewKMSClient(raw, http.DefaultClient); err == nil || !strings.Contains(err.Error(), "https") {
			t.Errorf("%s: err = %v, want a refusal naming https", raw, err)
		}
	}
	t.Setenv(linkpolicy.Env, "1")
	if _, err := NewKMSClient("http://kms.internal:16000/kms", http.DefaultClient); err == nil {
		t.Error("the development switch must not allow plain http to a remote KMS")
	}
	for _, raw := range []string{"http://127.0.0.1:16000/kms", "http://localhost:16000/kms", "http://[::1]:16000/kms"} {
		if _, err := NewKMSClient(raw, http.DefaultClient); err != nil {
			t.Errorf("%s with %s=1: %v", raw, linkpolicy.Env, err)
		}
	}
}

func TestKMSRedirectFromHTTPSToHTTPIsRefused(t *testing.T) {
	plain := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		t.Error("the key request reached the plain-http server")
	}))
	defer plain.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		http.Redirect(writer, request, plain.URL+request.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	httpClient := server.Client()
	httpClient.CheckRedirect = linkpolicy.NoDowngrade
	client, err := NewKMSClient(server.URL+"/kms", httpClient)
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.DecryptEDEK(hdfs.FileEncryptionInfo{KeyName: "k", KeyVersionName: "k@1",
		IV: []byte("0123456789abcdef"), EncryptedDataKey: []byte("e")})
	if err == nil || !errors.Is(err, linkpolicy.ErrDowngrade) {
		t.Fatalf("err = %v, want a refused downgrade", err)
	}
}
