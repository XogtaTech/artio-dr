package cloud

// Google Cloud Storage, spoken over the JSON API.
//
// GCS is reachable two ways, and both are here for a reason:
//
//	XML API   S3-compatible, authenticated with HMAC "interoperability" keys.
//	          Already covered by S3Client — set kind: GCS with an HMAC key pair
//	          and nothing below is involved.
//	JSON API  the native API, authenticated with a Google credential: a service
//	          account key, or the metadata server under workload identity.
//
// The native path exists because HMAC keys are the odd credential out. They are
// a compatibility shim that has to be minted per service account, and plenty of
// organisations disable interoperability at the project level outright — so a
// DR sink that can only speak HMAC is a sink that cannot be deployed there. The
// engine's GCS sink takes a service-account key or falls back to workload
// identity; this makes the Go tier match.
//
// Two details differ from S3 and Azure and are easy to get wrong:
//
//   - Object names are a single path segment in the JSON API, so "/" must be
//     percent-encoded as %2F. Leaving it raw silently addresses a different
//     object, or 404s.
//   - Integrity is CRC32C (Castagnoli), not MD5. GCS returns it for every
//     object including composites, so it is checked against the bytes actually
//     sent rather than trusted.
//
// No SDK is vendored, matching the rest of this package.

import (
	"bytes"
	"context"
	"crypto"
	"crypto/md5" // #nosec G501 -- for Content-MD5 / md5Hash, the integrity checksum the object store's API defines and verifies
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// gcsChunkSize is the resumable-upload chunk. GCS requires every chunk but the
// last to be a multiple of 256 KiB; PartSize (16 MiB) is 64 of them.
const gcsChunkSize = PartSize

// gcsScope is the OAuth scope for read-write object access. Deliberately not
// cloud-platform: a DR writer has no business holding a token that can
// administer the project.
const gcsScope = "https://www.googleapis.com/auth/devstorage.read_write"

// GCSAuth selects how requests are authenticated.
type GCSAuth string

const (
	// GCSAuthServiceAccount signs a JWT with a service-account key and
	// exchanges it for an access token.
	GCSAuthServiceAccount GCSAuth = "SERVICEACCOUNT"
	// GCSAuthMetadata takes a token from the GCE/GKE metadata server. This is
	// what workload identity looks like from inside a pod: no key material on
	// disk at all.
	GCSAuthMetadata GCSAuth = "METADATA"
	// GCSAuthNone sends no credential. Only useful against an emulator.
	GCSAuthNone GCSAuth = "NONE"
)

// GCSConfig describes one bucket.
type GCSConfig struct {
	Bucket string
	// Endpoint overrides https://storage.googleapis.com. Set it for a local
	// emulator or a private service endpoint.
	Endpoint string

	Auth GCSAuth

	// ServiceAccountJSON is the key file's contents, for GCSAuthServiceAccount.
	// Taking the bytes rather than a path lets the key come from a secret
	// manager without ever being written to disk.
	ServiceAccountJSON []byte

	// TokenEndpoint and MetadataEndpoint override the Google hosts. Tests set
	// them; nothing else should need to.
	TokenEndpoint    string
	MetadataEndpoint string

	MaxAttempts int
	RetryBase   time.Duration

	// SkipChecksumVerify turns off the comparison of the crc32c and md5Hash
	// GCS reports for a stored object with the ones computed from the bytes
	// sent (verify.go). It costs nothing and is on by default.
	SkipChecksumVerify bool

	HTTPClient *http.Client
}

// GCSClient is a JSON-API client scoped to one bucket.
type GCSClient struct {
	cfg      GCSConfig
	endpoint *url.URL
	http     *http.Client

	serviceAccount *gcsServiceAccount

	tokenMu     sync.Mutex
	token       string
	tokenExpiry time.Time
}

type gcsServiceAccount struct {
	ClientEmail string `json:"client_email"`
	PrivateKey  string `json:"private_key"`
	TokenURI    string `json:"token_uri"`
	Type        string `json:"type"`

	parsedKey *rsa.PrivateKey
}

func NewGCSClient(cfg GCSConfig) (*GCSClient, error) {
	if strings.TrimSpace(cfg.Bucket) == "" {
		return nil, errors.New("cloud: gcs bucket is required")
	}

	raw := cfg.Endpoint
	if raw == "" {
		raw = "https://storage.googleapis.com"
	}
	if !strings.Contains(raw, "://") {
		raw = "https://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("cloud: bad gcs endpoint %q: %w", cfg.Endpoint, err)
	}

	client := &GCSClient{cfg: cfg, endpoint: parsed}

	switch GCSAuth(strings.ToUpper(strings.TrimSpace(string(cfg.Auth)))) {
	case GCSAuthServiceAccount:
		account, err := parseServiceAccount(cfg.ServiceAccountJSON)
		if err != nil {
			return nil, err
		}
		client.serviceAccount = account
		client.cfg.Auth = GCSAuthServiceAccount

	case GCSAuthMetadata:
		client.cfg.Auth = GCSAuthMetadata

	case GCSAuthNone:
		client.cfg.Auth = GCSAuthNone

	default:
		return nil, fmt.Errorf(
			"cloud: gcs auth must be serviceAccount, metadata or none (got %q)", cfg.Auth)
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

// Bucket reports the bucket this client is scoped to.
func (c *GCSClient) Bucket() string { return c.cfg.Bucket }

// ── URLs ──────────────────────────────────────────────────────────────────

// objectURL addresses one object's metadata resource. The name is a single
// path segment, so every "/" in the key becomes %2F — the JSON API is not a
// filesystem API and treats a raw slash as a path separator.
func (c *GCSClient) objectURL(key string) string {
	return fmt.Sprintf("%s/storage/v1/b/%s/o/%s",
		c.base(), url.PathEscape(c.cfg.Bucket), gcsEscapeName(key))
}

func (c *GCSClient) uploadURL(key string, uploadType string) string {
	return fmt.Sprintf("%s/upload/storage/v1/b/%s/o?uploadType=%s&name=%s",
		c.base(), url.PathEscape(c.cfg.Bucket), uploadType, gcsEscapeName(key))
}

func (c *GCSClient) base() string {
	return strings.TrimSuffix(c.endpoint.String(), "/")
}

// gcsEscapeName percent-encodes an object name for use as a path segment,
// including the separators. url.PathEscape leaves "/" alone, which is exactly
// wrong here.
func gcsEscapeName(name string) string {
	var b strings.Builder
	for i := 0; i < len(name); i++ {
		ch := name[i]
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

// ── object resource ───────────────────────────────────────────────────────

// gcsObject is the subset of the object resource this client reads. Size is a
// string in the API because object sizes exceed what JSON numbers promise.
type gcsObject struct {
	Name   string `json:"name"`
	Size   string `json:"size"`
	CRC32C string `json:"crc32c"`
	MD5    string `json:"md5Hash"`
}

func (o gcsObject) size() (int64, error) {
	if o.Size == "" {
		return 0, nil
	}
	return strconv.ParseInt(o.Size, 10, 64)
}

// ── verbs ─────────────────────────────────────────────────────────────────

// Put uploads a whole object in one request.
func (c *GCSClient) Put(ctx context.Context, key string, body []byte, contentType string) error {
	req, err := c.newRequest(ctx, http.MethodPost, c.uploadURL(key, "media"), body)
	if err != nil {
		return err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	} else {
		req.Header.Set("Content-Type", "application/octet-stream")
	}
	// GCS verifies this against what it receives and rejects a mismatch, so a
	// corrupted transfer fails rather than landing as a valid-looking object.
	sent := gcsCRC32C(body)
	req.Header.Set("X-Goog-Hash", "crc32c="+sent)

	resp, err := c.send(req, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return gcsStatusError("POST", key, resp)
	}
	if c.cfg.SkipChecksumVerify {
		_, _ = io.Copy(io.Discard, resp.Body)
		return nil
	}
	// The response is the stored object's resource, which carries the
	// checksums GCS computed over what it stored. A body that does not decode
	// still committed; only the cross-check is lost.
	var object gcsObject
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&object); err != nil {
		return nil
	}
	if object.CRC32C != "" && object.CRC32C != sent {
		return &ChecksumMismatchError{Key: key, What: "crc32c", Sent: sent, Reported: object.CRC32C}
	}
	if object.MD5 != "" {
		sum := md5.Sum(body) // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
		if expected := base64.StdEncoding.EncodeToString(sum[:]); object.MD5 != expected {
			return &ChecksumMismatchError{Key: key, What: "md5Hash", Sent: expected, Reported: object.MD5}
		}
	}
	return nil
}

// Get retrieves an object's contents.
func (c *GCSClient) Get(ctx context.Context, key string) ([]byte, error) {
	req, err := c.newRequest(ctx, http.MethodGet, c.objectURL(key)+"?alt=media", nil)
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
		return nil, gcsStatusError("GET", key, resp)
	}
	return io.ReadAll(resp.Body)
}

// Exists reports whether an object is present.
func (c *GCSClient) Exists(ctx context.Context, key string) (bool, error) {
	_, err := c.stat(ctx, key)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Length returns an object's size, or ErrNotFound if it is absent.
func (c *GCSClient) Length(ctx context.Context, key string) (int64, error) {
	object, err := c.stat(ctx, key)
	if err != nil {
		return 0, err
	}
	return object.size()
}

// stat fetches the object resource — metadata only, no body.
func (c *GCSClient) stat(ctx context.Context, key string) (gcsObject, error) {
	req, err := c.newRequest(ctx, http.MethodGet, c.objectURL(key), nil)
	if err != nil {
		return gcsObject{}, err
	}
	resp, err := c.send(req, key)
	if err != nil {
		return gcsObject{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return gcsObject{}, fmt.Errorf("%w: %s", ErrNotFound, key)
	}
	if resp.StatusCode != http.StatusOK {
		return gcsObject{}, gcsStatusError("GET", key, resp)
	}
	var object gcsObject
	if err := json.NewDecoder(resp.Body).Decode(&object); err != nil {
		return gcsObject{}, fmt.Errorf("cloud: decode object resource for %s: %w", key, err)
	}
	return object, nil
}

// Delete removes an object. A missing object is reported as success, matching
// the S3 and Azure clients so the sink needs no per-backend branch when
// replaying a DELETE whose target was never copied.
func (c *GCSClient) Delete(ctx context.Context, key string) error {
	req, err := c.newRequest(ctx, http.MethodDelete, c.objectURL(key), nil)
	if err != nil {
		return err
	}
	return c.do(req, key, http.StatusOK, http.StatusNoContent, http.StatusNotFound)
}

// CreateBucket creates the bucket if it is not already there, reporting an
// existing bucket as success.
//
// Buckets are normally provisioned by whoever owns the project, and a DR
// service account often has no right to create one — so this is not called
// during replication. It exists for first-run setup and for exercising the
// client against an emulator.
func (c *GCSClient) CreateBucket(ctx context.Context, project string) error {
	body, err := json.Marshal(map[string]string{"name": c.cfg.Bucket})
	if err != nil {
		return err
	}
	target := fmt.Sprintf("%s/storage/v1/b?project=%s", c.base(), url.QueryEscape(project))
	req, err := c.newRequest(ctx, http.MethodPost, target, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	// 409 is "already there", which is the outcome asked for.
	return c.do(req, c.cfg.Bucket, http.StatusOK, http.StatusConflict)
}

// ── streaming upload ──────────────────────────────────────────────────────

// PutStream uploads from a reader, choosing a single request or a resumable
// session by size, and returns the SHA-256 taken over the bytes as they stream
// past.
//
// The SHA-256 is what the WORM journal records, for continuity with the other
// backends. The CRC32C computed alongside it is a different thing: it is
// checked against what GCS reports for the stored object, so a byte that
// changed in transit fails the copy rather than being journalled as good.
func (c *GCSClient) PutStream(ctx context.Context, key string, body io.Reader, contentType string) (UploadResult, error) {
	digest := sha256.New()
	checksum := crc32.New(gcsCRCTable)

	first := make([]byte, gcsChunkSize)
	n, err := io.ReadFull(body, first)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return UploadResult{}, fmt.Errorf("cloud: read %s: %w", key, err)
	}
	first = first[:n]
	digest.Write(first)
	_, _ = checksum.Write(first)

	if n < gcsChunkSize {
		if err := c.Put(ctx, key, first, contentType); err != nil {
			return UploadResult{}, err
		}
		return UploadResult{Bytes: int64(n), SHA256: hex.EncodeToString(digest.Sum(nil))}, nil
	}
	return c.putResumable(ctx, key, first, body, digest, checksum, contentType)
}

// putResumable drives a resumable upload session.
//
// Unlike an S3 multipart upload there is nothing to abort and nothing billed
// while incomplete: an abandoned session and its buffered data are discarded by
// the service, and the object does not exist until the final chunk commits it.
// A failed upload therefore leaves no debris and, importantly, leaves any
// previous version of the object untouched.
func (c *GCSClient) putResumable(ctx context.Context, key string, first []byte,
	rest io.Reader, digest, checksum io.Writer, contentType string) (UploadResult, error) {

	session, err := c.startResumable(ctx, key, contentType)
	if err != nil {
		return UploadResult{}, err
	}

	var offset int64
	chunk := first
	for {
		next := make([]byte, gcsChunkSize)
		read, err := io.ReadFull(rest, next)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return UploadResult{}, fmt.Errorf("cloud: read %s at offset %d: %w", key, offset, err)
		}
		last := read == 0
		object, err := c.uploadChunk(ctx, session, key, chunk, offset, last)
		if err != nil {
			return UploadResult{}, err
		}
		offset += int64(len(chunk))

		if last {
			sum := digest.(interface{ Sum([]byte) []byte }).Sum(nil)
			sent := gcsEncodeCRC(checksum.(interface{ Sum32() uint32 }).Sum32())
			// The service reports the CRC32C of what it stored. Comparing it
			// against what we computed while sending is the only check that
			// covers the whole path rather than one hop of it.
			if !c.cfg.SkipChecksumVerify && object.CRC32C != "" && object.CRC32C != sent {
				return UploadResult{}, &ChecksumMismatchError{
					Key: key, What: "crc32c", Sent: sent, Reported: object.CRC32C}
			}
			return UploadResult{Bytes: offset, SHA256: hex.EncodeToString(sum)}, nil
		}

		chunk = next[:read]
		_, _ = digest.Write(chunk)
		_, _ = checksum.Write(chunk)
	}
}

func (c *GCSClient) startResumable(ctx context.Context, key, contentType string) (string, error) {
	metadata, err := json.Marshal(map[string]string{"name": key})
	if err != nil {
		return "", fmt.Errorf("cloud: start upload %s: %w", key, err)
	}
	req, err := c.newRequest(ctx, http.MethodPost, c.uploadURL(key, "resumable"), metadata)
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json; charset=UTF-8")
	if contentType != "" {
		req.Header.Set("X-Upload-Content-Type", contentType)
	}

	resp, err := c.send(req, key)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", gcsStatusError("POST resumable", key, resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)

	session := resp.Header.Get("Location")
	if session == "" {
		return "", fmt.Errorf("cloud: start upload %s: no session URI returned", key)
	}
	return session, nil
}

// uploadChunk sends one chunk of a resumable session. Intermediate chunks are
// answered with 308; only the final one returns the object resource.
func (c *GCSClient) uploadChunk(ctx context.Context, session, key string,
	chunk []byte, offset int64, last bool) (gcsObject, error) {

	total := "*"
	if last {
		total = strconv.FormatInt(offset+int64(len(chunk)), 10)
	}
	contentRange := fmt.Sprintf("bytes %d-%d/%s", offset, offset+int64(len(chunk))-1, total)
	if len(chunk) == 0 {
		// A zero-length final chunk still has to commit the object, and the
		// range for "no bytes, total known" has its own spelling.
		contentRange = fmt.Sprintf("bytes */%s", total)
	}

	req, err := c.newRequest(ctx, http.MethodPut, session, chunk)
	if err != nil {
		return gcsObject{}, err
	}
	req.Header.Set("Content-Range", contentRange)

	resp, err := c.send(req, key)
	if err != nil {
		return gcsObject{}, err
	}
	defer resp.Body.Close()

	// 308 Resume Incomplete is the success answer for a non-final chunk.
	if resp.StatusCode == 308 {
		_, _ = io.Copy(io.Discard, resp.Body)
		if last {
			return gcsObject{}, fmt.Errorf(
				"cloud: %s: final chunk was answered 308, the upload did not commit", key)
		}
		return gcsObject{}, nil
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return gcsObject{}, gcsStatusError("PUT chunk", key, resp)
	}
	var object gcsObject
	if err := json.NewDecoder(resp.Body).Decode(&object); err != nil {
		// A committed object with an unreadable body is still committed; the
		// caller loses only the checksum cross-check.
		return gcsObject{}, nil
	}
	return object, nil
}

// ── CRC32C ────────────────────────────────────────────────────────────────

// gcsCRCTable is the Castagnoli polynomial. GCS uses CRC32C, not the IEEE
// CRC32 that crc32.ChecksumIEEE computes — they are different functions and
// silently produce different values for the same bytes.
var gcsCRCTable = crc32.MakeTable(crc32.Castagnoli)

func gcsCRC32C(body []byte) string {
	return gcsEncodeCRC(crc32.Checksum(body, gcsCRCTable))
}

// gcsEncodeCRC renders a CRC32C as GCS does: big-endian, base64.
func gcsEncodeCRC(sum uint32) string {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], sum)
	return base64.StdEncoding.EncodeToString(buf[:])
}

// ── request plumbing ──────────────────────────────────────────────────────

func (c *GCSClient) newRequest(ctx context.Context, method, target string, body []byte) (*http.Request, error) {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, reader)
	if err != nil {
		return nil, fmt.Errorf("cloud: build %s %s: %w", method, target, err)
	}
	if body != nil {
		req.ContentLength = int64(len(body))
		req.GetBody = func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(body)), nil
		}
	}
	token, err := c.accessToken(ctx)
	if err != nil {
		return nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	return req, nil
}

func (c *GCSClient) do(req *http.Request, key string, okStatuses ...int) error {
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
	return gcsStatusError(req.Method, key, resp)
}

func (c *GCSClient) send(req *http.Request, key string) (*http.Response, error) {
	return sendWithRetry(c.http, req, key, c.cfg.MaxAttempts, c.cfg.RetryBase, gcsStatusError)
}

// gcsStatusError surfaces the API's structured error message, which names the
// reason far better than the status alone.
func gcsStatusError(method, key string, resp *http.Response) error {
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	var payload struct {
		Error struct {
			Message string `json:"message"`
			Status  string `json:"status"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &payload); err == nil && payload.Error.Message != "" {
		return fmt.Errorf("cloud: %s %s: %s: %s", method, key, resp.Status, payload.Error.Message)
	}
	detail := strings.TrimSpace(string(body))
	if detail != "" {
		return fmt.Errorf("cloud: %s %s: %s: %s", method, key, resp.Status, detail)
	}
	return fmt.Errorf("cloud: %s %s: %s", method, key, resp.Status)
}

// ── credentials ───────────────────────────────────────────────────────────

func parseServiceAccount(raw []byte) (*gcsServiceAccount, error) {
	if len(raw) == 0 {
		return nil, errors.New("cloud: gcs serviceAccount auth requires the key JSON")
	}
	var account gcsServiceAccount
	if err := json.Unmarshal(raw, &account); err != nil {
		return nil, fmt.Errorf("cloud: gcs service account key is not valid JSON: %w", err)
	}
	if account.ClientEmail == "" || account.PrivateKey == "" {
		return nil, errors.New(
			"cloud: gcs service account key needs client_email and private_key")
	}
	block, _ := pem.Decode([]byte(account.PrivateKey))
	if block == nil {
		return nil, errors.New("cloud: gcs service account private_key is not PEM")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		// Older keys are PKCS#1.
		rsaKey, rsaErr := x509.ParsePKCS1PrivateKey(block.Bytes)
		if rsaErr != nil {
			return nil, fmt.Errorf("cloud: gcs service account private_key is unreadable: %w", err)
		}
		account.parsedKey = rsaKey
		return &account, nil
	}
	rsaKey, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("cloud: gcs service account key is %T, want RSA", parsed)
	}
	account.parsedKey = rsaKey
	return &account, nil
}

// accessToken returns a cached bearer token, refreshing before expiry.
//
// The refresh margin matters: a token that expires mid-batch fails copies that
// were about to succeed, and the retry uses the same expired token. Renewing a
// minute early costs one extra request an hour.
func (c *GCSClient) accessToken(ctx context.Context) (string, error) {
	if c.cfg.Auth == GCSAuthNone {
		return "", nil
	}

	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()

	if c.token != "" && time.Now().Before(c.tokenExpiry) {
		return c.token, nil
	}

	var token string
	var lifetime time.Duration
	var err error
	if c.cfg.Auth == GCSAuthMetadata {
		token, lifetime, err = c.metadataToken(ctx)
	} else {
		token, lifetime, err = c.serviceAccountToken(ctx)
	}
	if err != nil {
		return "", err
	}
	if lifetime > 2*time.Minute {
		lifetime -= time.Minute
	}
	c.token, c.tokenExpiry = token, time.Now().Add(lifetime)
	return token, nil
}

type gcsTokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"`
	Error       string `json:"error"`
	Description string `json:"error_description"`
}

// serviceAccountToken signs a JWT assertion with the account's private key and
// exchanges it for an access token.
func (c *GCSClient) serviceAccountToken(ctx context.Context) (string, time.Duration, error) {
	endpoint := c.cfg.TokenEndpoint
	if endpoint == "" {
		endpoint = c.serviceAccount.TokenURI
	}
	if endpoint == "" {
		endpoint = "https://oauth2.googleapis.com/token"
	}

	assertion, err := c.signedAssertion(endpoint)
	if err != nil {
		return "", 0, err
	}
	form := url.Values{
		"grant_type": []string{"urn:ietf:params:oauth:grant-type:jwt-bearer"},
		"assertion":  []string{assertion},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint,
		strings.NewReader(form.Encode()))
	if err != nil {
		return "", 0, fmt.Errorf("cloud: gcs token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return c.readToken(req, "token request")
}

// signedAssertion builds the RS256 JWT Google expects: a fixed header, claims
// naming the service account and the scope, signed with the account key.
func (c *GCSClient) signedAssertion(audience string) (string, error) {
	now := time.Now()
	header := base64URL([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, err := json.Marshal(map[string]any{
		"iss":   c.serviceAccount.ClientEmail,
		"scope": gcsScope,
		"aud":   audience,
		"iat":   now.Unix(),
		"exp":   now.Add(time.Hour).Unix(),
	})
	if err != nil {
		return "", fmt.Errorf("cloud: gcs assertion: %w", err)
	}
	signingInput := header + "." + base64URL(claims)
	sum := sha256.Sum256([]byte(signingInput))
	signature, err := rsa.SignPKCS1v15(rand.Reader, c.serviceAccount.parsedKey,
		crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("cloud: gcs assertion: sign: %w", err)
	}
	return signingInput + "." + base64URL(signature), nil
}

func base64URL(raw []byte) string {
	return base64.RawURLEncoding.EncodeToString(raw)
}

// metadataToken asks the instance metadata server for a token. This is the
// workload-identity path: no key material anywhere on disk.
func (c *GCSClient) metadataToken(ctx context.Context) (string, time.Duration, error) {
	endpoint := c.cfg.MetadataEndpoint
	if endpoint == "" {
		endpoint = "http://metadata.google.internal/computeMetadata/v1/" +
			"instance/service-accounts/default/token"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", 0, fmt.Errorf("cloud: gcs metadata token: %w", err)
	}
	// Required, and the whole point: it cannot be set by a browser or a
	// confused-deputy redirect, so it proves the caller meant to ask.
	req.Header.Set("Metadata-Flavor", "Google")
	return c.readToken(req, "metadata token")
}

func (c *GCSClient) readToken(req *http.Request, what string) (string, time.Duration, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("cloud: gcs %s: %w", what, err)
	}
	defer resp.Body.Close()

	payload, err := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	if err != nil {
		return "", 0, fmt.Errorf("cloud: gcs %s: %w", what, err)
	}
	var parsed gcsTokenResponse
	if err := json.Unmarshal(payload, &parsed); err != nil {
		return "", 0, fmt.Errorf("cloud: gcs %s: %w", what, err)
	}
	if parsed.Error != "" {
		return "", 0, fmt.Errorf("cloud: gcs %s refused: %s: %s",
			what, parsed.Error, parsed.Description)
	}
	if parsed.AccessToken == "" {
		return "", 0, fmt.Errorf("cloud: gcs %s returned no token (%s)", what, resp.Status)
	}
	return parsed.AccessToken, time.Duration(parsed.ExpiresIn) * time.Second, nil
}

// List returns every object name under a prefix, following pagination to the end.
func (c *GCSClient) List(ctx context.Context, prefix string) ([]string, error) {
	var names []string
	pageToken := ""
	for {
		target := fmt.Sprintf("%s/storage/v1/b/%s/o?prefix=%s",
			c.base(), url.PathEscape(c.cfg.Bucket), url.QueryEscape(prefix))
		if pageToken != "" {
			target += "&pageToken=" + url.QueryEscape(pageToken)
		}
		req, err := c.newRequest(ctx, http.MethodGet, target, nil)
		if err != nil {
			return nil, err
		}
		resp, err := c.send(req, prefix)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode != http.StatusOK {
			err := gcsStatusError("GET o?prefix", prefix, resp)
			_ = resp.Body.Close()
			return nil, err
		}
		var page struct {
			Items         []gcsObject `json:"items"`
			NextPageToken string      `json:"nextPageToken"`
		}
		decodeErr := json.NewDecoder(resp.Body).Decode(&page)
		_ = resp.Body.Close()
		if decodeErr != nil {
			return nil, fmt.Errorf("cloud: list %s: %w", prefix, decodeErr)
		}
		for _, item := range page.Items {
			names = append(names, item.Name)
		}
		if page.NextPageToken == "" {
			return names, nil
		}
		pageToken = page.NextPageToken
	}
}

// GetStream opens an object for reading; the caller closes it.
func (c *GCSClient) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	req, err := c.newRequest(ctx, http.MethodGet, c.objectURL(key)+"?alt=media", nil)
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
		return nil, gcsStatusError("GET", key, resp)
	}
	return guardStall(resp.Body), nil
}
