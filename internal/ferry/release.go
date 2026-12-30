package ferry

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
)

const (
	DefaultChunkSize = 1 << 20
	MinChunkSize     = 64 << 10
	MaxChunkSize     = 8 << 20
	MaxChunks        = 16_384
)

var portableName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,119}$`)
var reservedName = regexp.MustCompile(`(?i)^(con|prn|aux|nul|com[1-9]|lpt[1-9])(?:\.|$)`)

type Manifest struct {
	ID        string   `json:"id,omitempty"`
	Name      string   `json:"name"`
	Size      int64    `json:"size"`
	ChunkSize int      `json:"chunk_size"`
	SHA256    string   `json:"sha256"`
	Chunks    []string `json:"chunks"`
}

func checksum(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validDigest(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size && hex.EncodeToString(decoded) == value
}

func validArtifactName(name string) bool {
	return portableName.MatchString(name) && !reservedName.MatchString(name) && !strings.HasSuffix(name, ".")
}

func (m Manifest) manifestID() string {
	m.ID = ""
	encoded, _ := json.Marshal(m)
	return checksum(encoded)
}

func (m Manifest) Validate() error {
	if !validArtifactName(m.Name) || m.ChunkSize < MinChunkSize || m.ChunkSize > MaxChunkSize ||
		m.Size <= 0 || m.Size > int64(m.ChunkSize)*MaxChunks {
		return errors.New("invalid artifact name, length, or chunk size")
	}
	expectedChunks := int((m.Size-1)/int64(m.ChunkSize)) + 1
	if len(m.Chunks) != expectedChunks || !validDigest(m.SHA256) {
		return errors.New("invalid artifact digest or chunk count")
	}
	for _, digest := range m.Chunks {
		if !validDigest(digest) {
			return errors.New("invalid chunk digest")
		}
	}
	if m.ID != m.manifestID() {
		return errors.New("release ID does not match the manifest")
	}
	return nil
}

func (m Manifest) chunkLength(index int) int64 {
	return min(int64(m.ChunkSize), m.Size-int64(index)*int64(m.ChunkSize))
}

func (m Manifest) verifyChunk(index int, data []byte) bool {
	return int64(len(data)) == m.chunkLength(index) && checksum(data) == m.Chunks[index]
}

// Publish snapshots one artifact in a new directory. The manifest and payload
// become visible together after both are written and the directory is renamed.
func Publish(source, releaseDir string, chunkSize int) (Manifest, error) {
	input, err := os.Open(source)
	if err != nil {
		return Manifest{}, err
	}
	defer input.Close()

	info, err := input.Stat()
	if err != nil {
		return Manifest{}, err
	}
	name := filepath.Base(source)
	if !info.Mode().IsRegular() || !validArtifactName(name) || chunkSize < MinChunkSize ||
		chunkSize > MaxChunkSize || info.Size() == 0 || info.Size() > int64(chunkSize)*MaxChunks {
		return Manifest{}, errors.New("expected a nonempty regular file with a portable name and supported size")
	}
	if _, err := os.Stat(releaseDir); !errors.Is(err, os.ErrNotExist) {
		if err != nil {
			return Manifest{}, err
		}
		return Manifest{}, errors.New("release directory already exists")
	}
	parent := filepath.Dir(releaseDir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return Manifest{}, err
	}
	draft, err := os.MkdirTemp(parent, ".patchferry-release-")
	if err != nil {
		return Manifest{}, err
	}
	defer func() {
		if draft != "" {
			_ = os.Remove(filepath.Join(draft, "payload"))
			_ = os.Remove(filepath.Join(draft, "manifest.json"))
			_ = os.Remove(draft)
		}
	}()

	manifest := Manifest{Name: name, Size: info.Size(), ChunkSize: chunkSize}
	artifactHash := sha256.New()
	err = writeAtomic(filepath.Join(draft, "payload"), func(output *os.File) error {
		buf := make([]byte, chunkSize)
		for remaining := manifest.Size; remaining > 0; {
			length := min(remaining, int64(len(buf)))
			if _, err := io.ReadFull(input, buf[:length]); err != nil {
				return err
			}
			if _, err := output.Write(buf[:length]); err != nil {
				return err
			}
			_, _ = artifactHash.Write(buf[:length])
			manifest.Chunks = append(manifest.Chunks, checksum(buf[:length]))
			remaining -= length
		}
		var extra [1]byte
		if n, err := input.Read(extra[:]); n != 0 || err != io.EOF {
			return errors.New("artifact length changed during publication")
		}
		return nil
	})
	if err != nil {
		return Manifest{}, err
	}
	manifest.SHA256 = hex.EncodeToString(artifactHash.Sum(nil))
	manifest.ID = manifest.manifestID()
	encoded, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return Manifest{}, err
	}
	if err := os.WriteFile(filepath.Join(draft, "manifest.json"), encoded, 0o600); err != nil {
		return Manifest{}, err
	}
	if err := os.Rename(draft, releaseDir); err != nil {
		return Manifest{}, err
	}
	draft = ""
	return manifest, nil
}

func loadManifest(releaseDir string) (Manifest, error) {
	file, err := os.Open(filepath.Join(releaseDir, "manifest.json"))
	if err != nil {
		return Manifest{}, err
	}
	defer file.Close()
	var manifest Manifest
	if err := decodeJSON(file, &manifest, maxManifestJSON); err != nil {
		return Manifest{}, err
	}
	return manifest, manifest.Validate()
}

func writeAtomic(path string, write func(*os.File) error) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".patchferry-part-")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	writeErr := write(file)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	closeErr := file.Close()
	if err := errors.Join(writeErr, closeErr); err != nil {
		return err
	}
	return os.Rename(file.Name(), path)
}

func decodeJSON(source io.Reader, dest any, limit int64) error {
	data, err := io.ReadAll(io.LimitReader(source, limit+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > limit {
		return fmt.Errorf("JSON exceeds %d bytes", limit)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dest); err != nil {
		return err
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return errors.New("unexpected data after JSON value")
	}
	return nil
}
