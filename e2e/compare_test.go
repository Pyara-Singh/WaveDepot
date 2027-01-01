package e2e

import (
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"wavedepot/internal/ferry"
)

type paceOrigin struct{ http.ResponseWriter }

func (p paceOrigin) Write(b []byte) (int, error) {
	if p.Header().Get("Content-Type") == "application/octet-stream" {
		time.Sleep(time.Duration(len(b)) * 8 * time.Second / 1500000)
	}
	return p.ResponseWriter.Write(b)
}

// Hold the process count, worker limits, payload and link pacing fixed.
// Simulate legacy clients by withholding only scheduling negotiation.
func TestCompareSeedLimits(t *testing.T) {
	if os.Getenv("WAVEDEPOT_COMPARE") != "1" {
		t.Skip("set WAVEDEPOT_COMPARE=1 for the five-pair slow-link benchmark")
	}
	exe := buildCLI(t)
	data := make([]byte, (4<<20)+19)
	_, _ = rand.New(rand.NewSource(42)).Read(data)
	var legacy, adaptive [5]time.Duration
	if !t.Run("pairs", func(t *testing.T) {
		for i := range legacy {
			for _, mode := range []string{"legacy", "adaptive"} {
				t.Run(fmt.Sprintf("trial%d_%s", i+1, mode), func(t *testing.T) {
					t.Parallel()
					elapsed := compareRun(t, exe, data, mode)
					if mode == "legacy" {
						legacy[i] = elapsed
					} else {
						adaptive[i] = elapsed
					}
				})
			}
		}
	}) {
		return
	}
	slices.Sort(legacy[:])
	slices.Sort(adaptive[:])
	t.Logf("Median rollout, five runs per mode: legacy=%s adaptive=%s reduction=%.1f%%",
		legacy[2].Round(time.Millisecond), adaptive[2].Round(time.Millisecond),
		100*(1-float64(adaptive[2])/float64(legacy[2])))
}

func compareRun(t *testing.T, exe string, data []byte, mode string) time.Duration {
	root := t.TempDir()
	file := filepath.Join(root, "update.bin")
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	rel := filepath.Join(root, "release")
	m, err := ferry.Publish(file, rel, 512<<10)
	if err != nil {
		t.Fatal(err)
	}
	devices := []ferry.Device{testDevice("pilot", "lab", "pilot"), testDevice("lab-01", "lab", "stable"), testDevice("lab-02", "lab", "stable")}
	c, err := ferry.NewCoordinator(rel, devices, adminToken, 2*time.Second, ferry.SitePolicy{WaveSize: 1, OriginLimit: 1}, "pilot")
	if err != nil {
		t.Fatal(err)
	}
	handler := c.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/origin/") {
			w = paceOrigin{w}
		}
		if mode == "legacy" {
			r.Header.Del("X-WaveDepot-Scheduling")
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	f := &fleet{t: t, exe: exe, release: rel, address: srv.URL, client: &http.Client{Timeout: 3 * time.Second}}
	for _, d := range devices[1:] {
		f.launch(d.ID, d.Site, d.Ring, filepath.Join(root, d.ID), false, "-parallel", "3", "-poll", "250ms")
		f.wait(d.ID, "waiting")
	}
	begin := time.Now()
	f.launch("pilot", "lab", "pilot", filepath.Join(root, "pilot"), false, "-parallel", "3", "-poll", "250ms")
	for !f.status().Promotion.Allowed {
		if time.Since(begin) > 55*time.Second {
			t.Fatal("pilot timed out")
		}
		time.Sleep(25 * time.Millisecond)
	}
	seed := time.Since(begin)
	f.promote()
	for _, d := range devices[1:] {
		f.wait(d.ID, "staged")
	}
	total := time.Since(begin)
	for _, d := range devices {
		checkArtifact(t, filepath.Join(root, d.ID), m, data)
	}
	status := f.status()
	var peerBytes int64
	for _, n := range status.Nodes {
		peerBytes += n.PeerBytes
	}
	site := siteByName(t, status, "lab")
	if site.OriginPeak != 1 || site.OriginBytes != m.Size || peerBytes != 2*m.Size || len(status.Nodes) != 3 {
		t.Fatalf("incorrect transfer metrics: %+v", status)
	}
	for _, n := range status.Nodes {
		if n.PeerFailures != 0 || n.State != "staged" {
			t.Fatalf("unhealthy agent: %+v", n)
		}
	}
	if mode == "adaptive" && site.OriginThrottled != 0 {
		t.Fatalf("adaptive seed incurred %d cap rejections", site.OriginThrottled)
	}
	t.Logf("mode=%s pilot=%.3f total=%.3f throttled=%d origin=%d peers=%d peak=%d", mode, seed.Seconds(), total.Seconds(), site.OriginThrottled, site.OriginBytes, peerBytes, site.OriginPeak)
	return total
}
