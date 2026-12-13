package replication

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

// VerifyMode is how a sink checks a copy's content once it has landed. The
// configuration documents the modes (daemonconfig.HDFSCopyConfig.Verify);
// the ones a sink acts on itself are:
//
//	VerifySHA256  read the target back and compare its SHA-256 with the one
//	              computed over the source bytes as they streamed past.
//	              Costs one full read of every object or file written.
//
// Every other mode is either the default the sink always applies — the HDFS
// sink's length comparison — or a setting on the object-store client
// (checksum, none), which compares the checksum the store reports in the
// write's own response.
type VerifyMode string

const (
	VerifyChecksum VerifyMode = "checksum"
	VerifyNone     VerifyMode = "none"
	VerifyLength   VerifyMode = "length"
	VerifySHA256   VerifyMode = "sha256"
)

// ContentMismatchError reports a target whose content is not what was read
// from the source.
type ContentMismatchError struct {
	Target     string
	SourceHash string
	TargetHash string
	SourceSize int64
	TargetSize int64
}

func (e *ContentMismatchError) Error() string {
	return fmt.Sprintf("verify %s: source SHA-256 %s (%d bytes) but the target reads back as %s (%d bytes)",
		e.Target, e.SourceHash, e.SourceSize, e.TargetHash, e.TargetSize)
}

// ObjectReader is implemented by every object-store client this package is
// built against; it is what verify: sha256 reads back through.
type ObjectReader interface {
	GetStream(ctx context.Context, key string) (io.ReadCloser, error)
}

// hashStream reads a stream to its end, returning its SHA-256 and length.
func hashStream(ctx context.Context, stream io.Reader) (string, int64, error) {
	digest := sha256.New()
	n, err := io.Copy(digest, &contextReader{ctx: ctx, reader: stream})
	if err != nil {
		return "", n, err
	}
	return hex.EncodeToString(digest.Sum(nil)), n, nil
}

// verifyObject reads an uploaded object back and compares it with the
// digest computed while it was sent.
func (sink *ObjectSink) verifyObject(ctx context.Context, key, sourceHash string, sourceSize int64) error {
	if sink.Verify != VerifySHA256 {
		return nil
	}
	reader, ok := sink.Store.(ObjectReader)
	if !ok {
		return fmt.Errorf("object sink %s: verify sha256 needs a store that can read objects back", sink.Name)
	}
	body, err := reader.GetStream(ctx, key)
	if err != nil {
		return fmt.Errorf("verify %s: read back: %w", key, err)
	}
	defer body.Close()
	targetHash, targetSize, err := hashStream(ctx, body)
	if err != nil {
		return fmt.Errorf("verify %s: read back: %w", key, err)
	}
	if targetHash != sourceHash || targetSize != sourceSize {
		return &ContentMismatchError{Target: key, SourceHash: sourceHash, TargetHash: targetHash,
			SourceSize: sourceSize, TargetSize: targetSize}
	}
	return nil
}
