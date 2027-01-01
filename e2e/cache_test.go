package e2e

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

// Preserve the same device directory across independent agent and coordinator
// restarts. A digest hit is useful only after length and SHA-256 verification.
func TestCacheRecovery(t *testing.T) {
	exe := buildCLI(t)
	data := t.TempDir()
	pilot := testDevice("seed", "lab", "pilot")
	a := bytes.Repeat([]byte{1}, chunkSize)
	b := bytes.Repeat([]byte{2}, chunkSize)
	tail := []byte("unchanged short chunk")
	var corruptPath string
	cases := []struct {
		name   string
		chunks [][]byte
		origin int64
	}{
		{"legacy partial and repeated chunks", [][]byte{a, b, b, tail}, chunkSize + int64(len(tail))},
		{"reordered chunks and damaged cache", [][]byte{b, a, b, tail}, chunkSize},
		{"fully cached new release", [][]byte{b, b, a, a, tail}, 0},
	}
	for i, tc := range cases {
		if !t.Run(tc.name, func(t *testing.T) {
			artifact := bytes.Join(tc.chunks, nil)
			f, m := makeFleet(t, exe, t.TempDir(), artifact, pilot)
			switch i {
			case 0:
				legacy := filepath.Join(data, "cache", m.ID)
				if err := os.MkdirAll(legacy, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(legacy, "0"), a, 0600); err != nil {
					t.Fatal(err)
				}
				corruptPath = filepath.Join(data, "cache", "sha256", m.Chunks[1])
			case 1:
				// Same length, incorrect digest. Both references must be
				// invalidated, and a single fresh fetch repairs both.
				if err := os.WriteFile(corruptPath, a, 0600); err != nil {
					t.Fatal(err)
				}
			}
			f.launch(pilot.ID, pilot.Site, pilot.Ring, data, false, "-parallel", "4")
			node := f.wait(pilot.ID, "staged")
			checkArtifact(t, data, m, artifact)
			snapshot := f.status()
			if !snapshot.Promotion.Allowed || snapshot.OriginBytes != tc.origin || node.OriginBytes != tc.origin ||
				node.CacheBytes != m.Size-tc.origin || node.PeerBytes != 0 {
				t.Fatalf("wrong source accounting for verified output: %+v, origin=%d", node, snapshot.OriginBytes)
			}
		}) {
			return
		}
	}
}
