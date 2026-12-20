package cloud

// Azure Data Lake Storage Gen2, spoken over the Blob REST API.
//
// ADLS Gen2 is Azure Blob Storage with a hierarchical namespace, and it exposes
// two endpoints over the same data:
//
//	<account>.blob.core.windows.net   the Blob API   — objects, blocks
//	<account>.dfs.core.windows.net    the DFS API    — directories, atomic rename, ACLs
//
// This client uses the Blob endpoint. A DR sink writes whole files and deletes
// them; it never needs the directory semantics the DFS endpoint exists to
// provide, and the Blob endpoint is what SAS tokens are minted against —
// artio-ship hit exactly that, where a SAS valid for the SDK's blob endpoint
// was rejected by azcopy's dfs endpoint.
//
// The one thing given up is atomic rename, which an HNS account really does
// support server-side via the DFS endpoint and which would turn a renamed
// terabyte table from a re-copy into a metadata operation. That is a worthwhile
// optimisation and it is deliberately not here: it cannot be exercised against
// any local emulator, and an untested rename in a DR path is a liability. The
// sink falls back to copy-then-delete, which is what the S3 path does and is
// correct on any account, HNS or not.
//
// As with S3, no SDK is vendored — azure-sdk-for-go pulls a large dependency
// tree into a binary whose point is to be one static file.

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/md5" // #nosec G501 -- for Content-MD5 / md5Hash, the integrity checksum the object store's API defines and verifies
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// azureAPIVersion is the REST version every request declares. Pinned rather
// than tracking latest: the signing rules and the meaning of Content-Length in
// the string-to-sign are both version-dependent.
const azureAPIVersion = "2021-08-06"

// azureMaxBlocks is the hard ceiling the service places on one block blob.
// At the 16 MiB block size that is ~762 GiB per file — beyond any HDFS file
// this will meet, but a silent 400 at block 50,001 would be baffling, so the
// limit is checked and named.
const azureMaxBlocks = 50000

// AzureAuth selects how requests are authenticated.
type AzureAuth string

const (
	// AzureAuthSharedKey signs with the storage account key.
	AzureAuthSharedKey AzureAuth = "SHAREDKEY"
	// AzureAuthSAS appends a pre-minted shared-access signature. Nothing is
	// signed locally; the token carries its own permissions and expiry.
	AzureAuthSAS AzureAuth = "SAS"
	// AzureAuthOAuth uses an Entra ID service principal via client credentials.
	// This is the form most enterprises actually deploy, and the default in the
	// engine's Azure sink.
	AzureAuthOAuth AzureAuth = "OAUTH"
)

// AzureConfig describes one container endpoint.
type AzureConfig struct {
	// Account is the storage account name, e.g. "mycorp".
	Account string
	// Container is the ADLS filesystem (blob container) name.
	Container string
	// Endpoint overrides the derived https://<account>.blob.core.windows.net.
	// Set it for Azurite or a sovereign cloud.
	Endpoint string

	Auth AzureAuth

	// AccountKey is the base64 shared key, for AzureAuthSharedKey.
	AccountKey string
	// SASToken is the query string, with or without a leading "?".
	SASToken string

	// Service-principal credentials, for AzureAuthOAuth.
	TenantID     string
	ClientID     string
	ClientSecret string
	// TokenEndpoint overrides the Entra ID login host. Tests set it; nothing
	// else should need to.
	TokenEndpoint string

	MaxAttempts int
	RetryBase   time.Duration

	// SkipChecksumVerify turns off the comparison of the Content-MD5 Azure
	// returns for Put Blob and Put Block with the MD5 sent (verify.go). It
	// costs nothing and is on by default.
	SkipChecksumVerify bool

	HTTPClient *http.Client
}

// AzureClient is a Blob-endpoint client scoped to one container.
type AzureClient struct {
	cfg      AzureConfig
	endpoint *url.URL
	http     *http.Client
	key      []byte
	sas      url.Values

	tokenMu     sync.Mutex
	token       string
	tokenExpiry time.Time

	// dfsUnavailable latches atomic rename off once the DFS endpoint has
	// refused, so an account that cannot do it is asked once rather than once
	// per rename.
	dfsUnavailable atomic.Bool
}

func NewAzureClient(cfg AzureConfig) (*AzureClient, error) {
	if strings.TrimSpace(cfg.Account) == "" {
		return nil, errors.New("cloud: azure account is required")
	}
	if strings.TrimSpace(cfg.Container) == "" {
		return nil, errors.New("cloud: azure container is required")
	}

	raw := cfg.Endpoint
	if raw == "" {
		raw = "https://" + cfg.Account + ".blob.core.windows.net"
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("cloud: bad azure endpoint %q: %w", cfg.Endpoint, err)
	}

	client := &AzureClient{cfg: cfg, endpoint: parsed}

	switch AzureAuth(strings.ToUpper(strings.TrimSpace(string(cfg.Auth)))) {
	case AzureAuthSharedKey:
		if cfg.AccountKey == "" {
			return nil, errors.New("cloud: azure sharedKey auth requires an account key")
		}
		decoded, err := base64.StdEncoding.DecodeString(cfg.AccountKey)
		if err != nil {
			return nil, fmt.Errorf("cloud: azure account key is not valid base64: %w", err)
		}
		client.key = decoded
		client.cfg.Auth = AzureAuthSharedKey

	case AzureAuthSAS:
		if cfg.SASToken == "" {
			return nil, errors.New("cloud: azure sas auth requires a token")
		}
		values, err := url.ParseQuery(strings.TrimPrefix(cfg.SASToken, "?"))
		if err != nil {
			return nil, fmt.Errorf("cloud: azure sas token is not a valid query string: %w", err)
		}
		client.sas = values
		client.cfg.Auth = AzureAuthSAS

	case AzureAuthOAuth:
		if cfg.TenantID == "" || cfg.ClientID == "" || cfg.ClientSecret == "" {
			return nil, errors.New("cloud: azure oauth requires tenantId, clientId and clientSecret")
		}
		client.cfg.Auth = AzureAuthOAuth

	default:
		return nil, fmt.Errorf("cloud: azure auth must be sharedKey, sas or oauth (got %q)", cfg.Auth)
	}

	client.http = cfg.HTTPClient
	if client.http == nil {
		client.http = defaultHTTPClient()
	}
	if client.cfg.MaxAttempts <= 0 {
		client.cfg.MaxAttempts = 5
	}
	if client.cfg.RetryBase <= 0 {
		client.cfg.RetryBase = 200 * time.Millisecond
	}
	return client, nil
}

// Container reports the container this client is scoped to. Named to match the
// S3 client's Bucket() so the sink can log either without a special case.
func (c *AzureClient) Container() string { return c.cfg.Container }

// blobURL addresses a blob, or the container itself when key is empty. The
// container form must not carry a trailing slash — the service reads that as a
// blob whose name is empty and answers 400.
func (c *AzureClient) blobURL(key string) *url.URL {
	u := *c.endpoint
	// Azurite and other emulators serve the account as the first path segment;
	// a configured endpoint already includes it, so only append what is missing.
	base := strings.TrimSuffix(u.Path, "/") + "/" + c.cfg.Container
	if key == "" {
		u.Path, u.RawPath = base, base
		return &u
	}
	u.Path = base + "/" + key
	u.RawPath = base + "/" + escapeKey(key)
	return &u
}

// CreateContainer creates the container if it is not already there, reporting
// an existing container as success.
//
// Containers are normally provisioned by whoever owns the storage account, and
// a DR service principal often has no right to create one — so this is not
// called during replication. It exists for first-run setup and for exercising
// the signer against an emulator.
func (c *AzureClient) CreateContainer(ctx context.Context) error {
	query := url.Values{"restype": []string{"container"}}
	req, err := c.newRequest(ctx, http.MethodPut, "", query, nil)
	if err != nil {
		return err
	}
	if err := c.sign(req, nil); err != nil {
		return err
	}
	// 409 ContainerAlreadyExists is the answer, not a failure.
	return c.do(req, c.cfg.Container, http.StatusCreated, http.StatusConflict)
}

// ── verbs ─────────────────────────────────────────────────────────────────

// Put uploads a whole blob in one request.
func (c *AzureClient) Put(ctx context.Context, key string, body []byte, contentType string) error {
	req, err := c.newRequest(ctx, http.MethodPut, key, nil, body)
	if err != nil {
		return err
	}
	req.Header.Set("x-ms-blob-type", "BlockBlob")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	sum := md5.Sum(body) // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
	req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
	if err := c.sign(req, body); err != nil {
		return err
	}
	return c.doVerified(req, key, "Content-MD5", sum)
}

// doVerified performs an upload that must answer 201 and, unless verification
// is off, compares the Content-MD5 the service returns with the one sent.
func (c *AzureClient) doVerified(req *http.Request, key, what string, sent [md5.Size]byte) error {
	resp, err := c.send(req, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		return azureStatusError(req.Method, key, resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if c.cfg.SkipChecksumVerify {
		return nil
	}
	return checkContentMD5(key, what, resp.Header, sent)
}

// Get retrieves a blob.
func (c *AzureClient) Get(ctx context.Context, key string) ([]byte, error) {
	req, err := c.newRequest(ctx, http.MethodGet, key, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := c.sign(req, nil); err != nil {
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
		return nil, azureStatusError("GET", key, resp)
	}
	return io.ReadAll(resp.Body)
}

// GetStream opens a blob for reading; the caller closes it. Nothing is
// buffered whole: a data file never sits in the pod's memory.
func (c *AzureClient) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	req, err := c.newRequest(ctx, http.MethodGet, key, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := c.sign(req, nil); err != nil {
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
		return nil, azureStatusError("GET", key, resp)
	}
	return guardStall(resp.Body), nil
}

// Exists reports whether a blob is present, via Get Blob Properties.
func (c *AzureClient) Exists(ctx context.Context, key string) (bool, error) {
	resp, err := c.head(ctx, key)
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
		return false, azureStatusError("HEAD", key, resp)
	}
}

// Length returns a blob's size, or ErrNotFound if absent.
func (c *AzureClient) Length(ctx context.Context, key string) (int64, error) {
	resp, err := c.head(ctx, key)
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
		return 0, azureStatusError("HEAD", key, resp)
	}
}

func (c *AzureClient) head(ctx context.Context, key string) (*http.Response, error) {
	req, err := c.newRequest(ctx, http.MethodHead, key, nil, nil)
	if err != nil {
		return nil, err
	}
	if err := c.sign(req, nil); err != nil {
		return nil, err
	}
	return c.send(req, key)
}

// Delete removes a blob. A missing blob is reported as success, which suits
// replaying a DELETE whose target was never copied — the same contract the S3
// client offers, so the sink needs no per-backend branch.
func (c *AzureClient) Delete(ctx context.Context, key string) error {
	req, err := c.newRequest(ctx, http.MethodDelete, key, nil, nil)
	if err != nil {
		return err
	}
	if err := c.sign(req, nil); err != nil {
		return err
	}
	return c.do(req, key, http.StatusAccepted, http.StatusOK, http.StatusNotFound)
}

// ── block upload ──────────────────────────────────────────────────────────

// PutStream uploads from a reader, choosing a single Put Blob or a staged
// block upload by size, and returns the SHA-256 taken over the bytes as they
// stream past.
//
// Unlike S3 there is no abort verb: blocks staged against a blob that is never
// committed are uncommitted, invisible to reads, and garbage-collected by the
// service after a week. Nothing is deleted on the failure path on purpose —
// the only cleanup gesture available is deleting the blob itself, which in
// OVERWRITE mode would destroy the previous good version to tidy up staging
// for a write that failed. A week of invisible staging is the cheaper mistake.
func (c *AzureClient) PutStream(ctx context.Context, key string, body io.Reader, contentType string) (UploadResult, error) {
	digest := sha256.New()
	first := make([]byte, PartSize)
	n, err := io.ReadFull(body, first)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return UploadResult{}, fmt.Errorf("cloud: read %s: %w", key, err)
	}
	first = first[:n]
	digest.Write(first)

	if n < PartSize {
		if err := c.Put(ctx, key, first, contentType); err != nil {
			return UploadResult{}, err
		}
		return UploadResult{Bytes: int64(n), SHA256: hex.EncodeToString(digest.Sum(nil))}, nil
	}

	var blockIDs []string
	var total int64
	chunk := first
	for index := 0; ; index++ {
		if index >= azureMaxBlocks {
			return UploadResult{}, fmt.Errorf(
				"cloud: %s exceeds the %d-block limit at %d MiB blocks",
				key, azureMaxBlocks, PartSize>>20)
		}
		id := azureBlockID(index)
		if err := c.putBlock(ctx, key, id, chunk); err != nil {
			return UploadResult{}, err
		}
		blockIDs = append(blockIDs, id)
		total += int64(len(chunk))

		next := make([]byte, PartSize)
		read, err := io.ReadFull(body, next)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return UploadResult{}, fmt.Errorf("cloud: read %s block %d: %w", key, index+1, err)
		}
		if read == 0 {
			break
		}
		chunk = next[:read]
		digest.Write(chunk)
	}

	if err := c.putBlockList(ctx, key, blockIDs, contentType); err != nil {
		return UploadResult{}, err
	}
	return UploadResult{Bytes: total, SHA256: hex.EncodeToString(digest.Sum(nil))}, nil
}

// azureBlockID renders a block index as a base64 id. Every id for one blob must
// decode to the same byte length, so the index is zero-padded before encoding —
// a variable-width id is accepted for block 9 and rejected at block 10.
func azureBlockID(index int) string {
	return base64.StdEncoding.EncodeToString([]byte(fmt.Sprintf("%08d", index)))
}

func (c *AzureClient) putBlock(ctx context.Context, key, blockID string, body []byte) error {
	query := url.Values{
		"comp":    []string{"block"},
		"blockid": []string{blockID},
	}
	req, err := c.newRequest(ctx, http.MethodPut, key, query, body)
	if err != nil {
		return err
	}
	sum := md5.Sum(body) // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
	req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
	if err := c.sign(req, body); err != nil {
		return err
	}
	return c.doVerified(req, key, "block Content-MD5", sum)
}

type azureBlockList struct {
	XMLName xml.Name `xml:"BlockList"`
	Latest  []string `xml:"Latest"`
}

func (c *AzureClient) putBlockList(ctx context.Context, key string, blockIDs []string, contentType string) error {
	body, err := xml.Marshal(azureBlockList{Latest: blockIDs})
	if err != nil {
		return fmt.Errorf("cloud: commit %s: %w", key, err)
	}
	query := url.Values{"comp": []string{"blocklist"}}
	req, err := c.newRequest(ctx, http.MethodPut, key, query, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/xml")
	if contentType != "" {
		req.Header.Set("x-ms-blob-content-type", contentType)
	}
	sum := md5.Sum(body) // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
	req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
	if err := c.sign(req, body); err != nil {
		return err
	}
	return c.do(req, key, http.StatusCreated)
}

// ── request plumbing ──────────────────────────────────────────────────────

func (c *AzureClient) newRequest(ctx context.Context, method, key string,
	query url.Values, body []byte) (*http.Request, error) {

	u := c.blobURL(key)
	merged := url.Values{}
	for name, values := range query {
		merged[name] = values
	}
	// A SAS token is part of the URL, not a header, so it is merged in before
	// the request is built and stays out of the string-to-sign entirely.
	for name, values := range c.sas {
		merged[name] = values
	}
	if len(merged) > 0 {
		u.RawQuery = merged.Encode()
	}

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
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
	}
	req.Header.Set("x-ms-version", azureAPIVersion)
	req.Header.Set("x-ms-date", time.Now().UTC().Format(http.TimeFormat))
	// Stashed for the signer, which needs the un-escaped path and only those
	// query parameters that are part of the canonical resource.
	req.Header.Set(azureCanonicalPathHeader, u.EscapedPath())
	if len(query) > 0 {
		req.Header.Set(azureCanonicalQueryHeader, canonicalQuery(query))
	}
	return req, nil
}

// azureCanonicalPathHeader and azureCanonicalQueryHeader carry signing inputs
// between newRequest and sign. They are stripped before the request is sent;
// leaving an "x-ms-" header on the wire would change the canonical headers and
// invalidate the signature.
const (
	azureCanonicalPathHeader  = "X-Artio-Canonical-Path"
	azureCanonicalQueryHeader = "X-Artio-Canonical-Query"
)

func (c *AzureClient) sign(req *http.Request, body []byte) error {
	resourcePath := req.Header.Get(azureCanonicalPathHeader)
	rawQuery := req.Header.Get(azureCanonicalQueryHeader)
	req.Header.Del(azureCanonicalPathHeader)
	req.Header.Del(azureCanonicalQueryHeader)

	switch c.cfg.Auth {
	case AzureAuthSAS:
		// Nothing to sign: the token in the URL is the credential.
		return nil
	case AzureAuthOAuth:
		token, err := c.bearerToken(req.Context())
		if err != nil {
			// Fail here rather than sending unauthenticated and reporting the
			// service's 401: a rejected service-principal secret and a revoked
			// container grant are different operator problems.
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		return nil
	}

	stringToSign := c.stringToSign(req, resourcePath, rawQuery, body)
	mac := hmac.New(sha256.New, c.key)
	mac.Write([]byte(stringToSign))
	signature := base64.StdEncoding.EncodeToString(mac.Sum(nil))
	req.Header.Set("Authorization",
		fmt.Sprintf("SharedKey %s:%s", c.cfg.Account, signature))
	return nil
}

// stringToSign builds the Shared Key canonical string. The field order and the
// empty-Content-Length rule are both fixed by the API version declared above.
func (c *AzureClient) stringToSign(req *http.Request, resourcePath, rawQuery string, body []byte) string {
	contentLength := ""
	if len(body) > 0 {
		contentLength = strconv.Itoa(len(body))
	}

	fields := []string{
		req.Method,
		req.Header.Get("Content-Encoding"),
		req.Header.Get("Content-Language"),
		contentLength,
		req.Header.Get("Content-MD5"),
		req.Header.Get("Content-Type"),
		"", // Date — empty, because x-ms-date carries it
		req.Header.Get("If-Modified-Since"),
		req.Header.Get("If-Match"),
		req.Header.Get("If-None-Match"),
		req.Header.Get("If-Unmodified-Since"),
		req.Header.Get("Range"),
	}
	return strings.Join(fields, "\n") + "\n" +
		azureCanonicalHeaders(req.Header) +
		c.canonicalResource(resourcePath, rawQuery)
}

// azureCanonicalHeaders renders every x-ms-* header lowercased and sorted, one
// per line.
func azureCanonicalHeaders(header http.Header) string {
	var names []string
	for name := range header {
		lower := strings.ToLower(name)
		if strings.HasPrefix(lower, "x-ms-") {
			names = append(names, lower)
		}
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		// Header values may not contain newlines in the canonical form; the
		// service folds whitespace, so match it.
		value := strings.TrimSpace(strings.Join(header.Values(name), ","))
		b.WriteString(name)
		b.WriteByte(':')
		b.WriteString(value)
		b.WriteByte('\n')
	}
	return b.String()
}

// canonicalResource is the account name followed by the request's percent-
// encoded URI path, then one line per query parameter, sorted.
//
// Two details here are easy to get wrong and both were caught by signing
// against a real implementation rather than against this reading of the spec:
//
//   - It takes the path rather than rebuilding it from container and key.
//     Against a real account the path is "/<container>/<blob>" and the result
//     is "/<account>/<container>/<blob>"; against an emulator, which serves the
//     account as the first path segment, the account legitimately appears
//     twice, and a reconstructed path signs something the service never saw.
//   - The path is signed *encoded*, matching what goes on the wire. Keys
//     without spaces or non-ASCII sign identically either way, so a decoded
//     path passes every simple test and then rejects exactly the paths a Hive
//     warehouse produces.
func (c *AzureClient) canonicalResource(resourcePath, rawQuery string) string {
	var b strings.Builder
	b.WriteString("/")
	b.WriteString(c.cfg.Account)
	b.WriteString(resourcePath)

	if rawQuery == "" {
		return b.String()
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return b.String()
	}
	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, strings.ToLower(name))
	}
	sort.Strings(names)
	for _, name := range names {
		parameter := values[name]
		sort.Strings(parameter)
		b.WriteString("\n")
		b.WriteString(name)
		b.WriteString(":")
		b.WriteString(strings.Join(parameter, ","))
	}
	return b.String()
}

func (c *AzureClient) do(req *http.Request, key string, okStatuses ...int) error {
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
	return azureStatusError(req.Method, key, resp)
}

func (c *AzureClient) send(req *http.Request, key string) (*http.Response, error) {
	return sendWithRetry(c.http, req, key, c.cfg.MaxAttempts, c.cfg.RetryBase, azureStatusError)
}

// azureStatusError includes a bounded slice of the response body. Azure reports
// the reason both in an x-ms-error-code header and an XML body; the header is
// the stable machine-readable form, so lead with it.
func azureStatusError(method, key string, resp *http.Response) error {
	code := resp.Header.Get("x-ms-error-code")
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	detail := strings.TrimSpace(string(body))
	switch {
	case code != "" && detail != "":
		return fmt.Errorf("cloud: %s %s: %s: %s: %s", method, key, resp.Status, code, detail)
	case code != "":
		return fmt.Errorf("cloud: %s %s: %s: %s", method, key, resp.Status, code)
	case detail != "":
		return fmt.Errorf("cloud: %s %s: %s: %s", method, key, resp.Status, detail)
	default:
		return fmt.Errorf("cloud: %s %s: %s", method, key, resp.Status)
	}
}

// ── Entra ID client credentials ───────────────────────────────────────────

type azureTokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"`
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

// bearerToken returns a cached access token, refreshing it before it expires.
//
// The refresh margin matters more than it looks: a token that expires mid-batch
// fails copies that were about to succeed, and a DR sink retries those against
// the same expired token. Renewing a minute early costs one extra token request
// per hour.
func (c *AzureClient) bearerToken(ctx context.Context) (string, error) {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()

	if c.token != "" && time.Now().Before(c.tokenExpiry) {
		return c.token, nil
	}

	endpoint := c.cfg.TokenEndpoint
	if endpoint == "" {
		endpoint = "https://login.microsoftonline.com/" + c.cfg.TenantID + "/oauth2/v2.0/token"
	}
	form := url.Values{
		"grant_type":    []string{"client_credentials"},
		"client_id":     []string{c.cfg.ClientID},
		"client_secret": []string{c.cfg.ClientSecret},
		"scope":         []string{"https://storage.azure.com/.default"},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint,
		strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("cloud: azure token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.http.Do(req)
	if err != nil {
		return "", fmt.Errorf("cloud: azure token request: %w", err)
	}
	defer resp.Body.Close()

	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return "", fmt.Errorf("cloud: azure token response: %w", err)
	}
	var parsed azureTokenResponse
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return "", fmt.Errorf("cloud: azure token response: %w", err)
	}
	if parsed.Error != "" {
		return "", fmt.Errorf("cloud: azure token request refused: %s: %s",
			parsed.Error, parsed.Description)
	}
	if parsed.AccessToken == "" {
		return "", fmt.Errorf("cloud: azure token request returned no token (%s)", resp.Status)
	}

	lifetime := time.Duration(parsed.ExpiresIn) * time.Second
	if lifetime > 2*time.Minute {
		lifetime -= time.Minute
	}
	c.token = parsed.AccessToken
	c.tokenExpiry = time.Now().Add(lifetime)
	return c.token, nil
}

// azureListResult is the paginated Blob-endpoint listing response.
type azureListResult struct {
	XMLName    xml.Name `xml:"EnumerationResults"`
	NextMarker string   `xml:"NextMarker"`
	Blobs      struct {
		Blob []struct {
			Name string `xml:"Name"`
		} `xml:"Blob"`
	} `xml:"Blobs"`
}

// List returns every blob name under a prefix, following pagination to the end.
func (c *AzureClient) List(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	marker := ""
	for {
		query := url.Values{
			"restype": []string{"container"},
			"comp":    []string{"list"},
			"prefix":  []string{prefix},
		}
		if marker != "" {
			query.Set("marker", marker)
		}
		req, err := c.newRequest(ctx, http.MethodGet, "", query, nil)
		if err != nil {
			return nil, err
		}
		if err := c.sign(req, nil); err != nil {
			return nil, err
		}
		resp, err := c.send(req, prefix)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			err := azureStatusError("GET ?comp=list", prefix, resp)
			_ = resp.Body.Close()
			return nil, err
		}
		var result azureListResult
		decodeErr := xml.NewDecoder(resp.Body).Decode(&result)
		_ = resp.Body.Close()
		if decodeErr != nil {
			return nil, fmt.Errorf("cloud: list %s: %w", prefix, decodeErr)
		}
		for _, blob := range result.Blobs.Blob {
			names = append(names, blob.Name)
		}
		if result.NextMarker == "" {
			return names, nil
		}
		marker = result.NextMarker
	}
}

// ── atomic rename, over the DFS endpoint ──────────────────────────────────

// Rename moves a blob, or a whole directory, server-side.
//
// This is the one thing the Blob endpoint cannot do and the DFS endpoint can.
// On a hierarchical-namespace account the rename is a metadata operation over
// the whole subtree, so moving a terabyte-scale table costs one request instead
// of re-copying every file. On any other account it is not available.
//
// Reports whether the rename happened. (false, nil) means "not available for
// this account, endpoint or credential" and the caller falls back to
// copy-then-delete, which is correct everywhere. Only a real failure — one that
// leaves the store in a state the caller must not paper over — returns an error.
//
// Availability is latched after the first refusal. Without that, an account
// without a hierarchical namespace would pay a wasted round trip on every
// rename, forever.
func (c *AzureClient) Rename(ctx context.Context, from, to string) (bool, error) {
	if c.dfsUnavailable.Load() {
		return false, nil
	}
	target, ok := c.dfsURL(to)
	if !ok {
		// No DFS endpoint can be derived — an emulator, or a custom host. Latch
		// rather than re-deriving the same answer per rename.
		c.disableDFS("no DFS endpoint for " + c.endpoint.Host)
		return false, nil
	}

	req, err := c.newRequestTo(ctx, http.MethodPut, target, nil)
	if err != nil {
		return false, err
	}
	// The source is a path within the same filesystem, percent-encoded. It is
	// a header rather than a body, which is why rename is atomic: the service
	// re-parents the directory entry instead of walking it.
	req.Header.Set("x-ms-rename-source",
		"/"+c.cfg.Container+"/"+escapeKey(from))
	if err := c.sign(req, nil); err != nil {
		return false, err
	}

	resp, err := c.send(req, to)
	if err != nil {
		// The DFS host may not resolve at all. That is a property of the
		// deployment, not of this rename.
		c.disableDFS(err.Error())
		return false, nil
	}
	defer resp.Body.Close()

	switch resp.StatusCode {
	case http.StatusCreated, http.StatusOK:
		_, _ = io.Copy(io.Discard, resp.Body)
		return true, nil

	case http.StatusNotFound:
		// The source was never copied here — replication may have started after
		// the file was written. The generic path reads the destination from the
		// primary and gets it right; this one cannot.
		_, _ = io.Copy(io.Discard, resp.Body)
		return false, nil

	case http.StatusBadRequest, http.StatusConflict, http.StatusForbidden,
		http.StatusNotImplemented:
		// A non-hierarchical account rejects rename outright, and a Blob-scoped
		// SAS is not honoured by the DFS endpoint — the mismatch artio-ship hit
		// between its SDK and azcopy. Neither will start working; latch.
		c.disableDFS(azureStatusError("PUT rename", to, resp).Error())
		return false, nil

	default:
		return false, azureStatusError("PUT rename", to, resp)
	}
}

// disableDFS latches atomic rename off, logging the reason once so an operator
// who enabled it can see why it is not being used.
func (c *AzureClient) disableDFS(reason string) {
	if c.dfsUnavailable.CompareAndSwap(false, true) {
		log.Printf("artio-dr: atomic rename unavailable on %s, falling back to "+
			"copy-then-delete for every rename: %s", c.cfg.Account, reason)
	}
}

// dfsURL rewrites a Blob-endpoint URL to the DFS endpoint. They are the same
// account and the same data behind two hostnames, so only the label changes.
// A host without a ".blob." label — an emulator, a custom endpoint — has no
// DFS equivalent to derive.
func (c *AzureClient) dfsURL(key string) (*url.URL, bool) {
	if !strings.Contains(c.endpoint.Host, ".blob.") {
		return nil, false
	}
	u := *c.endpoint
	u.Host = strings.Replace(u.Host, ".blob.", ".dfs.", 1)
	base := strings.TrimSuffix(u.Path, "/") + "/" + c.cfg.Container
	u.Path = base + "/" + key
	u.RawPath = base + "/" + escapeKey(key)
	if len(c.sas) > 0 {
		// A SAS is part of the URL rather than a header. Carried over so a
		// token that IS valid for the DFS endpoint works; one that is not gets
		// a 403 and latches the feature off.
		u.RawQuery = c.sas.Encode()
	}
	return &u, true
}

// newRequestTo builds a request against an already-constructed URL, for the DFS
// endpoint. The canonical resource is stashed the same way as for blob
// requests: the account name plus this request's encoded path.
func (c *AzureClient) newRequestTo(ctx context.Context, method string, u *url.URL, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), reader)
	if err != nil {
		return nil, fmt.Errorf("cloud: build %s %s: %w", method, u, err)
	}
	if body != nil {
		req.ContentLength = int64(len(body))
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
	}
	req.Header.Set("x-ms-version", azureAPIVersion)
	req.Header.Set("x-ms-date", time.Now().UTC().Format(http.TimeFormat))
	req.Header.Set(azureCanonicalPathHeader, u.EscapedPath())
	return req, nil
}
