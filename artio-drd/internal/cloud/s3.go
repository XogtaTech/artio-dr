// Package cloud speaks the S3 REST API directly, signing requests with
// SigV4.
//
// No SDK is vendored. The daemon already hand-rolls its Thrift and Prometheus
// surfaces for the same reason: aws-sdk-go-v2 pulls a large dependency tree
// into a binary whose whole point is to be a single static file with no runtime
// dependencies. What a DR sink needs of S3 is four verbs.
//
// One client covers three of the four providers artio-ship supports, because
// they all speak the S3 API: AWS proper, S3-compatible stores (MinIO, Wasabi,
// Backblaze), and GCS through its HMAC interoperability endpoint. ADLS Gen2 is
// a genuinely different API — different signing, blocks instead of parts, no
// abort verb — and lives in azure.go behind the same method set.
package cloud

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

const (
	algorithm       = "AWS4-HMAC-SHA256"
	service         = "s3"
	emptyPayloadSHA = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

// ErrNotFound is returned for 404 responses so callers can distinguish "absent"
// from "failed" — WORM generation probing depends on that difference.
var ErrNotFound = errors.New("cloud: object not found")

// S3Config describes one bucket endpoint.
type S3Config struct {
	// Endpoint is the service URL. Empty means AWS proper, derived from Region.
	// Set it for MinIO (http://minio:9000) or GCS interop
	// (https://storage.googleapis.com).
	Endpoint string
	Region   string
	Bucket   string

	AccessKeyID     string
	SecretAccessKey string
	SessionToken    string

	// PathStyle addresses objects as <endpoint>/<bucket>/<key> rather than
	// <bucket>.<endpoint>/<key>. Required by MinIO and most S3-compatible
	// stores, which do not provision per-bucket DNS.
	PathStyle bool

	// MaxAttempts bounds retries of a single request. Object stores throttle
	// with 503 SlowDown under exactly the sustained load a DR mirror produces,
	// so no retry means a batch fails for a condition that clears in a second.
	// Zero selects the default.
	MaxAttempts int
	// RetryBase is the first backoff interval; each attempt doubles it.
	RetryBase time.Duration

	// SkipChecksumVerify turns off the comparison of the ETag S3 returns
	// with the MD5 of what was sent (verify.go). It costs nothing and is on
	// by default; set this only for an S3-compatible store that returns a
	// hex ETag that is not the body's MD5.
	SkipChecksumVerify bool

	HTTPClient *http.Client
}

type S3Client struct {
	cfg      S3Config
	endpoint *url.URL
	http     *http.Client
}

func NewS3Client(cfg S3Config) (*S3Client, error) {
	if cfg.Bucket == "" {
		return nil, errors.New("cloud: bucket is required")
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	raw := cfg.Endpoint
	if raw == "" {
		raw = "https://s3." + cfg.Region + ".amazonaws.com"
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("cloud: bad endpoint %q: %w", cfg.Endpoint, err)
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = defaultHTTPClient()
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 5
	}
	if cfg.RetryBase <= 0 {
		cfg.RetryBase = 200 * time.Millisecond
	}
	return &S3Client{cfg: cfg, endpoint: parsed, http: httpClient}, nil
}

func (c *S3Client) Bucket() string { return c.cfg.Bucket }

// objectURL builds the request URL for a key, honouring the addressing style.
func (c *S3Client) objectURL(key string) *url.URL {
	u := *c.endpoint
	escaped := escapeKey(key)
	if c.cfg.PathStyle {
		u.Path = "/" + c.cfg.Bucket
		u.RawPath = "/" + c.cfg.Bucket
	} else {
		u.Host = c.cfg.Bucket + "." + u.Host
		u.Path = ""
		u.RawPath = ""
	}
	// An empty key addresses the bucket itself, for listing. It must not gain a
	// trailing slash — S3 reads that as an object whose name is empty.
	if key != "" {
		u.Path += "/" + key
		u.RawPath += "/" + escaped
	} else if u.Path == "" {
		u.Path, u.RawPath = "/", "/"
	}
	return &u
}

// escapeKey percent-encodes a key for both the URL and the SigV4 canonical
// request. S3 keeps "/" as a path separator and does not encode the unreserved
// set; url.PathEscape alone gets this wrong for several characters.
func escapeKey(key string) string {
	var b strings.Builder
	for i := 0; i < len(key); i++ {
		ch := key[i]
		switch {
		case (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '-' || ch == '_' || ch == '.' || ch == '~' || ch == '/':
			b.WriteByte(ch)
		default:
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}

// Put uploads an object. The body is buffered because SigV4 needs the payload
// digest up front; DR objects are HDFS blocks, so this is bounded by block size
// rather than by dataset size.
func (c *S3Client) Put(ctx context.Context, key string, body []byte, contentType string) error {
	req, err := c.newRequest(ctx, http.MethodPut, key, body)
	if err != nil {
		return err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	return c.do(req, key, http.StatusOK)
}

// Get retrieves an object.
func (c *S3Client) Get(ctx context.Context, key string) ([]byte, error) {
	req, err := c.newRequest(ctx, http.MethodGet, key, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.send(req, key)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, statusError("GET", key, resp)
	}
	return io.ReadAll(resp.Body)
}

// Exists reports whether a key is present. Used by the WORM path to decide
// whether a write needs a new generation.
func (c *S3Client) Exists(ctx context.Context, key string) (bool, error) {
	req, err := c.newRequest(ctx, http.MethodHead, key, nil)
	if err != nil {
		return false, err
	}
	resp, err := c.send(req, key)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, statusError("HEAD", key, resp)
	}
}

// Length returns an object's size, or ErrNotFound if it is absent. Used by the
// WORM reseed check, which needs the stored length without fetching the body.
func (c *S3Client) Length(ctx context.Context, key string) (int64, error) {
	req, err := c.newRequest(ctx, http.MethodHead, key, nil)
	if err != nil {
		return 0, err
	}
	resp, err := c.send(req, key)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return resp.ContentLength, nil
	case http.StatusNotFound:
		return 0, fmt.Errorf("%w: %s", ErrNotFound, key)
	default:
		return 0, statusError("HEAD", key, resp)
	}
}

// Delete removes an object. S3 reports deleting an absent key as success, which
// suits replaying a DELETE whose target was never copied.
func (c *S3Client) Delete(ctx context.Context, key string) error {
	req, err := c.newRequest(ctx, http.MethodDelete, key, nil)
	if err != nil {
		return err
	}
	return c.do(req, key, http.StatusNoContent, http.StatusOK, http.StatusNotFound)
}

func (c *S3Client) do(req *http.Request, key string, okStatuses ...int) error {
	resp, err := c.send(req, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	for _, status := range okStatuses {
		if resp.StatusCode == status {
			_, _ = io.Copy(io.Discard, resp.Body)
			return nil
		}
	}
	return statusError(req.Method, key, resp)
}

// send signs the request and performs it via the shared retry loop. Signing
// waits until here so that every header a caller adds after building the
// request — Content-MD5 on the uploads — is covered by the signature.
func (c *S3Client) send(req *http.Request, key string) (*http.Response, error) {
	c.sign(req)
	return sendWithRetry(c.http, req, key, c.cfg.MaxAttempts, c.cfg.RetryBase, statusError)
}

func statusError(method, key string, resp *http.Response) error {
	// S3 puts the reason in an XML body; include a bounded slice of it, since
	// the status alone rarely says why.
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	detail := strings.TrimSpace(string(body))
	if detail != "" {
		return fmt.Errorf("cloud: %s %s: %s: %s", method, key, resp.Status, detail)
	}
	return fmt.Errorf("cloud: %s %s: %s", method, key, resp.Status)
}

func (c *S3Client) newRequest(ctx context.Context, method, key string, body []byte) (*http.Request, error) {
	return c.newRequestWithQuery(ctx, method, key, nil, body)
}

func (c *S3Client) newRequestWithQuery(ctx context.Context, method, key string,
	query url.Values, body []byte) (*http.Request, error) {
	u := c.objectURL(key)
	// SigV4 signs the canonical query string, so set it before signing and use
	// the same value on the wire — any divergence is a signature mismatch.
	u.RawQuery = canonicalQuery(query)
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), reader)
	if err != nil {
		return nil, fmt.Errorf("cloud: build %s %s: %w", method, key, err)
	}
	if body != nil {
		req.ContentLength = int64(len(body))
	}
	payloadHash := emptyPayloadSHA
	if len(body) > 0 {
		sum := sha256.Sum256(body)
		payloadHash = hex.EncodeToString(sum[:])
	}
	req.Header.Set("X-Amz-Content-Sha256", payloadHash)
	return req, nil
}

// canonicalQuery renders query parameters as SigV4 requires: sorted by key,
// each component RFC3986-escaped, valueless keys rendered as "key=".
func canonicalQuery(query url.Values) string {
	if len(query) == 0 {
		return ""
	}
	keys := make([]string, 0, len(query))
	for key := range query {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var parts []string
	for _, key := range keys {
		values := query[key]
		if len(values) == 0 {
			parts = append(parts, rfc3986Escape(key)+"=")
			continue
		}
		sort.Strings(values)
		for _, value := range values {
			parts = append(parts, rfc3986Escape(key)+"="+rfc3986Escape(value))
		}
	}
	return strings.Join(parts, "&")
}

// rfc3986Escape percent-encodes everything outside the unreserved set. Go's
// url.QueryEscape renders a space as "+", which SigV4 rejects.
func rfc3986Escape(value string) string {
	var b strings.Builder
	for i := 0; i < len(value); i++ {
		ch := value[i]
		switch {
		case (ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') ||
			(ch >= '0' && ch <= '9') ||
			ch == '-' || ch == '_' || ch == '.' || ch == '~':
			b.WriteByte(ch)
		default:
			fmt.Fprintf(&b, "%%%02X", ch)
		}
	}
	return b.String()
}

// sign applies SigV4 to the request; the payload hash was set when the
// request was built.
func (c *S3Client) sign(req *http.Request) {
	now := time.Now().UTC()
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	u := req.URL
	payloadHash := req.Header.Get("X-Amz-Content-Sha256")

	req.Header.Set("Host", u.Host)
	req.Host = u.Host
	req.Header.Set("X-Amz-Date", amzDate)
	if c.cfg.SessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", c.cfg.SessionToken)
	}

	signedHeaders := []string{"host", "x-amz-content-sha256", "x-amz-date"}
	canonicalHeaders := "host:" + u.Host + "\n" +
		"x-amz-content-sha256:" + payloadHash + "\n" +
		"x-amz-date:" + amzDate + "\n"
	if md5 := req.Header.Get("Content-MD5"); md5 != "" {
		// S3 itself refuses a Content-MD5 it did not sign ("headers present
		// in the request which were not signed"); MinIO and the in-process
		// fake never minded. Sorted first, as canonical headers must be.
		signedHeaders = append([]string{"content-md5"}, signedHeaders...)
		canonicalHeaders = "content-md5:" + md5 + "\n" + canonicalHeaders
	}
	if c.cfg.SessionToken != "" {
		// Canonical headers must stay sorted; security-token follows the others.
		signedHeaders = append(signedHeaders, "x-amz-security-token")
		canonicalHeaders += "x-amz-security-token:" + c.cfg.SessionToken + "\n"
	}
	signedHeaderList := strings.Join(signedHeaders, ";")

	canonicalURI := u.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		u.RawQuery,
		canonicalHeaders,
		signedHeaderList,
		payloadHash,
	}, "\n")

	scope := dateStamp + "/" + c.cfg.Region + "/" + service + "/aws4_request"
	crSum := sha256.Sum256([]byte(canonicalRequest))
	stringToSign := strings.Join([]string{
		algorithm, amzDate, scope, hex.EncodeToString(crSum[:]),
	}, "\n")

	signingKey := hmacSHA256(
		hmacSHA256(
			hmacSHA256(
				hmacSHA256([]byte("AWS4"+c.cfg.SecretAccessKey), dateStamp),
				c.cfg.Region),
			service),
		"aws4_request")
	signature := hex.EncodeToString(hmacSHA256(signingKey, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"%s Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		algorithm, c.cfg.AccessKeyID, scope, signedHeaderList, signature))
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// CreateBucket creates the bucket if it is not already there, reporting an
// existing bucket as success.
//
// Buckets are normally provisioned by whoever owns the account, and a DR
// principal often has no right to create one — so this is not called during
// replication. It exists for first-run setup and for exercising the client
// against a local S3 implementation.
func (c *S3Client) CreateBucket(ctx context.Context) error {
	req, err := c.newRequest(ctx, http.MethodPut, "", nil)
	if err != nil {
		return err
	}
	// 409 covers both BucketAlreadyExists and BucketAlreadyOwnedByYou, which is
	// the outcome asked for.
	return c.do(req, c.cfg.Bucket, http.StatusOK, http.StatusConflict)
}

// listResult is the paginated ListObjectsV2 response.
type listResult struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	IsTruncated           bool     `xml:"IsTruncated"`
	NextContinuationToken string   `xml:"NextContinuationToken"`
	Contents              []struct {
		Key string `xml:"Key"`
	} `xml:"Contents"`
}

// List returns every key under a prefix, following pagination to the end.
//
// The sink needs this because object stores have no directories: removing or
// moving an HDFS directory means acting on every key beneath it, and the set of
// keys is only knowable by asking the store.
func (c *S3Client) List(ctx context.Context, prefix string) ([]string, error) {
	var keys []string
	token := ""
	for {
		query := url.Values{
			"list-type": []string{"2"},
			"prefix":    []string{prefix},
		}
		if token != "" {
			query.Set("continuation-token", token)
		}
		req, err := c.newRequestWithQuery(ctx, http.MethodGet, "", query, nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.send(req, prefix)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			err := statusError("GET ?list-type=2", prefix, resp)
			_ = resp.Body.Close()
			return nil, err
		}
		var result listResult
		decodeErr := xml.NewDecoder(resp.Body).Decode(&result)
		_ = resp.Body.Close()
		if decodeErr != nil {
			return nil, fmt.Errorf("cloud: list %s: %w", prefix, decodeErr)
		}
		for _, item := range result.Contents {
			keys = append(keys, item.Key)
		}
		// A truncated page with no token would loop forever; treat it as the end
		// rather than spinning.
		if !result.IsTruncated || result.NextContinuationToken == "" {
			return keys, nil
		}
		token = result.NextContinuationToken
	}
}

// GetStream opens an object for reading; the caller closes it. Nothing is
// buffered beyond the transport's own, so a copy of a large object costs
// a chunk of memory rather than its size.
func (c *S3Client) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	req, err := c.newRequest(ctx, http.MethodGet, key, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.send(req, key)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode != http.StatusOK {
		defer resp.Body.Close()
		return nil, statusError("GET", key, resp)
	}
	return guardStall(resp.Body), nil
}
