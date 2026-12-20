package cloud

// Content verification of uploads.
//
// Every upload already sends a digest of its body with the request
// (Content-MD5 on S3 and Azure, X-Goog-Hash crc32c on GCS), and the store
// refuses a body that does not match it — that covers bytes damaged between
// this process and the store. What the checks in this file add is the other
// half: the checksum the store reports for what it stored, in the response to
// the write itself, is compared with the one computed from the bytes that were
// sent. They cost nothing, because the value is already in a response this
// client reads, and they are on unless a client's config says
// SkipChecksumVerify.
//
// Where a store's reported value is not a plain content digest — an S3 ETag
// under SSE-KMS or SSE-C, an ETag that is not hex — there is nothing to
// compare, and the request-side digest is the check that ran. A store that
// reports a digest that disagrees fails the upload.
//
// Reading the object back and hashing it is a separate, costed option that
// lives in the replication sink (verify: sha256), not here.

import (
	"crypto/md5" // #nosec G501 -- for Content-MD5 / md5Hash, the integrity checksum the object store's API defines and verifies
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// ChecksumMismatchError reports a store that holds something other than what
// was sent.
type ChecksumMismatchError struct {
	Key      string
	What     string // e.g. "ETag", "part 3 ETag", "crc32c", "Content-MD5"
	Sent     string
	Reported string
}

func (e *ChecksumMismatchError) Error() string {
	return fmt.Sprintf("cloud: %s: the store reports %s %s but %s was sent — the object is corrupt",
		e.Key, e.What, e.Reported, e.Sent)
}

// s3ETagIsMD5 reports whether an S3 response's ETag can be read as the MD5 of
// the body. AWS documents it as the MD5 for a single PUT that is unencrypted
// or SSE-S3; under SSE-KMS (aws:kms, aws:kms:dsse) or SSE-C it is not.
func s3ETagIsMD5(header http.Header) bool {
	if strings.HasPrefix(strings.ToLower(header.Get("x-amz-server-side-encryption")), "aws:kms") {
		return false
	}
	if header.Get("x-amz-server-side-encryption-customer-algorithm") != "" {
		return false
	}
	return true
}

func unquoteETag(etag string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(etag), `"`))
}

func isHexMD5(value string) bool {
	if len(value) != 32 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// checkS3ETag compares a single-part ETag with the MD5 of the body sent.
func checkS3ETag(key, what string, header http.Header, sent [md5.Size]byte) error {
	reported := unquoteETag(header.Get("ETag"))
	if !s3ETagIsMD5(header) || !isHexMD5(reported) {
		return nil
	}
	expected := hex.EncodeToString(sent[:])
	if reported != expected {
		return &ChecksumMismatchError{Key: key, What: what, Sent: expected, Reported: reported}
	}
	return nil
}

// s3MultipartETag is the ETag S3 gives a completed multipart upload: the MD5
// of the concatenated binary part MD5s, a dash, and the part count.
func s3MultipartETag(partMD5s [][md5.Size]byte) string {
	whole := md5.New() // #nosec G401 -- Content-MD5 / md5Hash is the transfer-integrity checksum the object store's API defines and checks; it detects corruption and protects nothing; nosemgrep: go.lang.security.audit.crypto.use_of_weak_crypto.use-of-md5
	for _, sum := range partMD5s {
		whole.Write(sum[:])
	}
	return hex.EncodeToString(whole.Sum(nil)) + "-" + strconv.Itoa(len(partMD5s))
}

// checkS3MultipartETag compares a completed upload's ETag with the one the
// parts imply. An ETag that is not of the "<md5>-<parts>" form is a store that
// computes it differently, and there is nothing to compare.
func checkS3MultipartETag(key string, header http.Header, etag string, partMD5s [][md5.Size]byte) error {
	reported := unquoteETag(etag)
	dash := strings.LastIndexByte(reported, '-')
	if !s3ETagIsMD5(header) || dash < 0 || !isHexMD5(reported[:dash]) {
		return nil
	}
	if _, err := strconv.Atoi(reported[dash+1:]); err != nil {
		return nil
	}
	expected := s3MultipartETag(partMD5s)
	if reported != expected {
		return &ChecksumMismatchError{Key: key, What: "multipart ETag", Sent: expected, Reported: reported}
	}
	return nil
}

// checkContentMD5 compares a base64 Content-MD5 response header (Azure Put
// Blob and Put Block return one) with the MD5 sent.
func checkContentMD5(key, what string, header http.Header, sent [md5.Size]byte) error {
	reported := strings.TrimSpace(header.Get("Content-MD5"))
	if reported == "" {
		return nil
	}
	expected := base64.StdEncoding.EncodeToString(sent[:])
	if reported != expected {
		return &ChecksumMismatchError{Key: key, What: what, Sent: expected, Reported: reported}
	}
	return nil
}
