package ferry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"sync"
	"time"
)

// Recheck immediately on file metadata changes, and periodically rehash
// unchanged files without reading a large artifact on every heartbeat.
type fileIntegrity struct {
	mu      sync.Mutex
	info    os.FileInfo
	checked time.Time
	valid   bool
}

func (v *fileIntegrity) matches(ctx context.Context, path string, manifest Manifest) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	file, err := os.Open(path)
	if err != nil {
		v.info = nil
		return false
	}
	defer file.Close()
	before, err := file.Stat()
	if err != nil || !before.Mode().IsRegular() || before.Size() != manifest.Size {
		v.info = nil
		return false
	}
	if sameVersion(v.info, before) && time.Since(v.checked) < 30*time.Second {
		return v.valid
	}
	hash := sha256.New()
	length, err := io.Copy(hash, io.LimitReader(contextReader{ctx, file}, manifest.Size+1))
	after, statErr := os.Stat(path)
	if err != nil || statErr != nil || !sameVersion(before, after) {
		v.info = nil
		return false
	}
	v.info, v.checked = after, time.Now()
	v.valid = length == manifest.Size && hex.EncodeToString(hash.Sum(nil)) == manifest.SHA256
	return v.valid
}

func sameVersion(a, b os.FileInfo) bool {
	return a != nil && b != nil && os.SameFile(a, b) && a.Size() == b.Size() && a.ModTime() == b.ModTime()
}

type contextReader struct {
	ctx context.Context
	io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}
