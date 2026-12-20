package icebergrepl

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/xogtatech/artio-dr/artio-drd/internal/cloud"
)

// errKeyNotFound is what Get and Length answer for a key the store does not
// hold; the replicator compares it with errors.Is against the cloud stores'
// cloud.ErrNotFound, so a missing file reads the same on every side.
var errKeyNotFound = cloud.ErrNotFound

// localStore is an on-premises lake on a mounted filesystem: the third store,
// beside S3/GCS and Azure. It exists so the directions the cloud replication
// serves — on-prem to cloud, cloud to on-prem, and on-prem to on-prem — share
// one implementation with the cloud ones. Nothing buffers an object whole:
// GetStream hands back the open file, PutStream writes through a temp file and
// renames, which is the same atomicity the daemon's own object sink gives a
// target on shared storage.
type localStore struct{ root string }

func newLocalStore(root string) (*localStore, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("local store: %w", err)
	}
	info, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("local store: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("local store: %s is not a directory", abs)
	}
	return &localStore{root: abs}, nil
}

// key resolves a lake key (the path under the warehouse) to a path on disk,
// refusing anything that would leave the root — a metadata location with ..
// in it is a corrupted source, not a path to follow.
func (s *localStore) key(key string) (string, error) {
	clean := strings.TrimPrefix(key, "/")
	target := filepath.Clean(filepath.Join(s.root, clean))
	if target != s.root && !strings.HasPrefix(target, s.root+string(filepath.Separator)) {
		return "", fmt.Errorf("local store: %q leaves the root", key)
	}
	return target, nil
}

func (s *localStore) Get(ctx context.Context, key string) ([]byte, error) {
	path, err := s.key(key)
	if err != nil {
		return nil, err
	}
	body, err := os.ReadFile(path) // #nosec G304 -- s.key confines the key under the configured lake root
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("%w: %s", errKeyNotFound, key)
	}
	return body, err
}

func (s *localStore) GetStream(ctx context.Context, key string) (io.ReadCloser, error) {
	path, err := s.key(key)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path) // #nosec G304 -- s.key confines the key under the configured lake root
	if os.IsNotExist(err) {
		return nil, fmt.Errorf("%w: %s", errKeyNotFound, key)
	}
	return f, err
}

func (s *localStore) Exists(ctx context.Context, key string) (bool, error) {
	path, err := s.key(key)
	if err != nil {
		return false, err
	}
	_, err = os.Stat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	return err == nil, err
}

func (s *localStore) Length(ctx context.Context, key string) (int64, error) {
	path, err := s.key(key)
	if err != nil {
		return 0, err
	}
	info, err := os.Stat(path)
	if os.IsNotExist(err) {
		return 0, fmt.Errorf("%w: %s", errKeyNotFound, key)
	}
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}

func (s *localStore) Put(ctx context.Context, key string, body []byte, contentType string) error {
	path, err := s.key(key)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil { // #nosec G301 -- an on-premises lake directory: the query engines' users read the replicated tables, as on the source lake
		return err
	}
	return os.WriteFile(path, body, 0o644) // #nosec G306 -- an on-premises lake file: the query engines' users read the replicated tables, as on the source lake
}

func (s *localStore) PutStream(ctx context.Context, key string, body io.Reader, contentType string) (cloud.UploadResult, error) {
	path, err := s.key(key)
	if err != nil {
		return cloud.UploadResult{}, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil { // #nosec G301 -- an on-premises lake directory: the query engines' users read the replicated tables, as on the source lake
		return cloud.UploadResult{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".repl-*")
	if err != nil {
		return cloud.UploadResult{}, err
	}
	defer os.Remove(tmp.Name())
	n, err := io.Copy(tmp, body)
	if err != nil {
		_ = tmp.Close()
		return cloud.UploadResult{}, fmt.Errorf("local store: write %s: %w", key, err)
	}
	if err := tmp.Close(); err != nil {
		return cloud.UploadResult{}, err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return cloud.UploadResult{}, err
	}
	return cloud.UploadResult{Bytes: n}, nil
}
