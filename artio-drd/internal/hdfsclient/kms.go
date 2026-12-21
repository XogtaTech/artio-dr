package hdfsclient

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	krb "github.com/jcmturner/gokrb5/v8/client"
	"github.com/jcmturner/gokrb5/v8/spnego"
	"github.com/xogtatech/artio-dr/artio-drd/internal/linkpolicy"
	"github.com/xogtatech/artio-dr/third_party/hdfs"
)

const maxKMSResponseBytes = 1 << 20

// HTTPDoer is implemented by http.Client and gokrb5's SPNEGO client.
type HTTPDoer interface {
	Do(request *http.Request) (*http.Response, error)
}

// KMSClient decrypts NameNode-provided EDEKs through Hadoop KMS REST.
type KMSClient struct {
	baseURL *url.URL
	http    HTTPDoer
}

// NewKMSClient creates a KMS decryptor. baseURL is the KMS service root, such
// as https://kms.internal:16000/kms, without the /v1 API suffix. It must be
// https: the KMS answers with data encryption keys, so plain http would hand
// them to anyone on the path. Plain http is accepted only to a loopback
// address with ARTIO_ALLOW_LOOPBACK_HTTP=1 (see linkpolicy), for development.
func NewKMSClient(baseURL string, httpClient HTTPDoer) (*KMSClient, error) {
	parsed, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("parse KMS URL: %w", err)
	}
	if parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, errors.New("KMS URL must have a host and no credentials, query, or fragment")
	}
	if err := linkpolicy.CheckParsed("KMS URL", parsed); err != nil {
		return nil, err
	}
	if httpClient == nil {
		return nil, errors.New("KMS HTTP client is required")
	}
	parsed.Path = strings.TrimSuffix(parsed.Path, "/")
	return &KMSClient{baseURL: parsed, http: httpClient}, nil
}

// NewSPNEGOKMSClient authenticates Hadoop KMS requests with the same Kerberos
// credentials used for HDFS. spn is normally HTTP/<kms-fqdn>.
func NewSPNEGOKMSClient(baseURL string, kerberosClient *krb.Client, httpClient *http.Client, spn string) (*KMSClient, error) {
	if kerberosClient == nil || httpClient == nil || strings.TrimSpace(spn) == "" {
		return nil, errors.New("a Kerberos client, an HTTP client and a KMS SPN are required")
	}
	// A redirect must never take the key request from https to http. The
	// SPNEGO client wraps this check rather than replacing it.
	if httpClient.CheckRedirect == nil {
		httpClient.CheckRedirect = linkpolicy.NoDowngrade
	}
	return NewKMSClient(baseURL, spnego.NewClient(kerberosClient, httpClient, spn))
}

func (client *KMSClient) DecryptEDEK(info hdfs.FileEncryptionInfo) ([]byte, error) {
	if strings.TrimSpace(info.KeyName) == "" || strings.TrimSpace(info.KeyVersionName) == "" {
		return nil, errors.New("KMS key name and version are required")
	}
	// url.PathEscape leaves "." and ".." intact and url.JoinPath would then
	// clean them out of the path, so refuse them (and "/") outright.
	if v := info.KeyVersionName; v == "." || v == ".." || strings.Contains(v, "/") {
		return nil, fmt.Errorf("KMS key version name %q is not a single path segment", v)
	}
	endpoint, err := url.JoinPath(client.baseURL.String(), "v1", "keyversion", url.PathEscape(info.KeyVersionName), "_eek") // #nosec G125 -- the version name is refused above if it is ".", ".." or contains "/", and PathEscape escapes the rest, so it stays one segment under /v1/keyversion/
	if err != nil {
		return nil, fmt.Errorf("build KMS URL: %w", err)
	}
	requestURL, err := url.Parse(endpoint)
	if err != nil {
		return nil, fmt.Errorf("parse KMS request URL: %w", err)
	}
	query := requestURL.Query()
	query.Set("eek_op", "decrypt")
	requestURL.RawQuery = query.Encode()

	payload := struct {
		Name     string `json:"name"`
		IV       string `json:"iv"`
		Material string `json:"material"`
	}{
		Name:     info.KeyName,
		IV:       base64.StdEncoding.EncodeToString(info.IV),
		Material: base64.StdEncoding.EncodeToString(info.EncryptedDataKey),
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	request, err := http.NewRequest(http.MethodPost, requestURL.String(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")

	response, err := client.http.Do(request)
	if err != nil {
		return nil, fmt.Errorf("KMS decrypt request: %w", err)
	}
	defer response.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(response.Body, maxKMSResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read KMS response: %w", err)
	}
	if len(responseBody) > maxKMSResponseBytes {
		return nil, errors.New("KMS response exceeds size limit")
	}
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("KMS decrypt returned HTTP %d", response.StatusCode)
	}
	var result struct {
		Material string `json:"material"`
	}
	if err := json.Unmarshal(responseBody, &result); err != nil {
		return nil, fmt.Errorf("decode KMS response: %w", err)
	}
	key, err := decodeBase64(result.Material)
	if err != nil {
		return nil, fmt.Errorf("decode KMS key material: %w", err)
	}
	if len(key) != 16 && len(key) != 24 && len(key) != 32 {
		return nil, fmt.Errorf("KMS returned invalid AES key length %d", len(key))
	}
	return key, nil
}

func decodeBase64(value string) ([]byte, error) {
	encodings := []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	}
	var err error
	for _, encoding := range encodings {
		decoded, decodeErr := encoding.DecodeString(value)
		if decodeErr == nil {
			return decoded, nil
		}
		err = decodeErr
	}
	return nil, err
}
