package cloud

import (
	"bytes"
	"context"
	"crypto/md5" // #nosec G501 -- for Content-MD5 / md5Hash, the integrity checksum the object store's API defines and verifies
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
)

// PartSize is the chunk size for chunked uploads on both backends. S3 requires at least 5 MiB
// for every part but the last; 16 MiB keeps the part count low for the
// multi-gigabyte files a DR mirror carries without holding much heap.
const PartSize = 16 << 20

// SinglePutLimit is the largest object written with one PUT. Above it the
// upload is chunked — S3 refuses a single PUT over 5 GiB outright, and holding
// a whole file in memory is unreasonable long before that.
const SinglePutLimit = PartSize

// UploadResult describes a completed upload.
type UploadResult struct {
	Bytes  int64
	SHA256 string
}

// PutStream uploads from a reader, choosing a single PUT or a multipart upload
// by size, and returns the SHA-256 computed over the bytes as they stream past.
//
// The digest is taken here rather than by re-reading the object: a DR sink has
// to record what it actually sent, and reading it back would both cost a second
// transfer and describe the wrong thing if the store mangled it.
func (c *S3Client) PutStream(ctx context.Context, key string, body io.Reader, contentType string) (UploadResult, error) {
	digest := sha256.New()
	first := make([]byte, PartSize)
	n, err := io.ReadFull(body, first)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return UploadResult{}, fmt.Errorf("cloud: read %s: %w", key, err)
	}
	first = first[:n]
	digest.Write(first)

	// Anything that fits in one part goes as a single PUT: multipart costs
	// three round trips and leaves debris behind if it is interrupted.
	if n < PartSize {
		if err := c.putWithIntegrity(ctx, key, first, contentType); err != nil {
			return UploadResult{}, err
		}
		return UploadResult{Bytes: int64(n), SHA256: hex.EncodeToString(digest.Sum(nil))}, nil
	}
	return c.putMultipart(ctx, key, first, body, digest, contentType)
}

// putWithIntegrity sends Content-MD5 so the store verifies the body it received
// rather than trusting the transfer.
func (c *S3Client) putWithIntegrity(ctx context.Context, key string, body []byte, contentType string) error {
	req, err := c.newRequest(ctx, http.MethodPut, key, body)
	if err != nil {
		return err
	}
	sum := md5.Sum(body) // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
	req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.send(req, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return statusError(req.Method, key, resp)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if c.cfg.SkipChecksumVerify {
		return nil
	}
	return checkS3ETag(key, "ETag", resp.Header, sum)
}

type initiateResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	UploadID string   `xml:"UploadId"`
}

type completedPart struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeResult struct {
	XMLName xml.Name `xml:"CompleteMultipartUploadResult"`
	ETag    string   `xml:"ETag"`
}

type completeUpload struct {
	XMLName xml.Name        `xml:"CompleteMultipartUpload"`
	Parts   []completedPart `xml:"Part"`
}

func (c *S3Client) putMultipart(ctx context.Context, key string, first []byte,
	rest io.Reader, digest io.Writer, contentType string) (UploadResult, error) {

	uploadID, err := c.createMultipartUpload(ctx, key, contentType)
	if err != nil {
		return UploadResult{}, err
	}

	// Any failure past this point leaves parts billed and invisible until the
	// upload is aborted, so abort on every error path.
	var parts []completedPart
	var partMD5s [][md5.Size]byte
	var total int64
	abort := func(cause error) (UploadResult, error) {
		if abortErr := c.abortMultipartUpload(context.WithoutCancel(ctx), key, uploadID); abortErr != nil {
			return UploadResult{}, fmt.Errorf("%w (and abort failed: %v)", cause, abortErr)
		}
		return UploadResult{}, cause
	}

	chunk := first
	for partNumber := 1; ; partNumber++ {
		etag, sum, err := c.uploadPart(ctx, key, uploadID, partNumber, chunk)
		if err != nil {
			return abort(err)
		}
		parts = append(parts, completedPart{PartNumber: partNumber, ETag: etag})
		partMD5s = append(partMD5s, sum)
		total += int64(len(chunk))

		next := make([]byte, PartSize)
		n, err := io.ReadFull(rest, next)
		if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
			return abort(fmt.Errorf("cloud: read %s part %d: %w", key, partNumber+1, err))
		}
		if n == 0 {
			break
		}
		chunk = next[:n]
		_, _ = digest.Write(chunk)
	}

	if err := c.completeMultipartUpload(ctx, key, uploadID, parts, partMD5s); err != nil {
		return abort(err)
	}
	sum := digest.(interface{ Sum([]byte) []byte }).Sum(nil)
	return UploadResult{Bytes: total, SHA256: hex.EncodeToString(sum)}, nil
}

func (c *S3Client) createMultipartUpload(ctx context.Context, key, contentType string) (string, error) {
	query := url.Values{"uploads": []string{""}}
	req, err := c.newRequestWithQuery(ctx, http.MethodPost, key, query, []byte{})
	if err != nil {
		return "", err
	}
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := c.send(req, key)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", statusError("POST ?uploads", key, resp)
	}
	var result initiateResult
	if err := xml.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("cloud: create multipart %s: %w", key, err)
	}
	if result.UploadID == "" {
		return "", fmt.Errorf("cloud: create multipart %s: no upload id returned", key)
	}
	return result.UploadID, nil
}

func (c *S3Client) uploadPart(ctx context.Context, key, uploadID string, partNumber int, body []byte) (string, [md5.Size]byte, error) {
	query := url.Values{
		"partNumber": []string{strconv.Itoa(partNumber)},
		"uploadId":   []string{uploadID},
	}
	req, err := c.newRequestWithQuery(ctx, http.MethodPut, key, query, body)
	sum := md5.Sum(body) // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
	if err != nil {
		return "", sum, err
	}
	req.Header.Set("Content-MD5", base64.StdEncoding.EncodeToString(sum[:]))

	resp, err := c.send(req, key)
	if err != nil {
		return "", sum, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", sum, statusError(fmt.Sprintf("PUT part %d", partNumber), key, resp)
	}
	etag := resp.Header.Get("ETag")
	if etag == "" {
		return "", sum, fmt.Errorf("cloud: upload part %d of %s: no ETag returned", partNumber, key)
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	if !c.cfg.SkipChecksumVerify {
		if err := checkS3ETag(key, fmt.Sprintf("part %d ETag", partNumber), resp.Header, sum); err != nil {
			return "", sum, err
		}
	}
	return etag, sum, nil
}

func (c *S3Client) completeMultipartUpload(ctx context.Context, key, uploadID string, parts []completedPart, partMD5s [][md5.Size]byte) error {
	body, err := xml.Marshal(completeUpload{Parts: parts})
	if err != nil {
		return fmt.Errorf("cloud: complete multipart %s: %w", key, err)
	}
	query := url.Values{"uploadId": []string{uploadID}}
	req, err := c.newRequestWithQuery(ctx, http.MethodPost, key, query, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/xml")

	resp, err := c.send(req, key)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return statusError("POST complete", key, resp)
	}
	// S3 can return 200 and then report failure inside the body — a completion
	// that is only checked by status code can silently leave a broken object.
	payload, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if len(payload) > 0 && !xmlHasElement(payload, "CompleteMultipartUploadResult") {
		return fmt.Errorf("cloud: complete multipart %s: %s", key, string(payload))
	}
	if c.cfg.SkipChecksumVerify {
		return nil
	}
	var result completeResult
	if xml.Unmarshal(payload, &result) != nil || result.ETag == "" {
		// A completion with no readable ETag still completed; only the
		// whole-object cross-check is lost, the per-part ones ran.
		return nil
	}
	return checkS3MultipartETag(key, resp.Header, result.ETag, partMD5s)
}

func (c *S3Client) abortMultipartUpload(ctx context.Context, key, uploadID string) error {
	query := url.Values{"uploadId": []string{uploadID}}
	req, err := c.newRequestWithQuery(ctx, http.MethodDelete, key, query, nil)
	if err != nil {
		return err
	}
	return c.do(req, key, http.StatusNoContent, http.StatusOK, http.StatusNotFound)
}

func xmlHasElement(payload []byte, name string) bool {
	decoder := xml.NewDecoder(bytes.NewReader(payload))
	for {
		token, err := decoder.Token()
		if err != nil {
			return false
		}
		if start, ok := token.(xml.StartElement); ok && start.Name.Local == name {
			return true
		}
	}
}
