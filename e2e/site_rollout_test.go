package e2e

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"wavedepot/internal/ferry"
)

func TestSiteRolloutSlowLink(t *testing.T) {
	exe := buildCLI(t)
	artifact := make([]byte, 4*chunkSize+19)
	_, _ = rand.New(rand.NewSource(42)).Read(artifact)
	root := t.TempDir()
	source := filepath.Join(root, "update.bin")
	if err := os.WriteFile(source, artifact, 0600); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(root, "release")
	manifest, err := ferry.Publish(source, release, chunkSize)
	if err != nil {
		t.Fatal(err)
	}
	const ttl = 3 * time.Second
	devices := []ferry.Device{testDevice("pilot", "headquarters", "pilot"), testDevice("hq-stable", "headquarters", "stable")}
	for _, id := range []string{"branch-01", "branch-02", "branch-03", "branch-04"} {
		devices = append(devices, testDevice(id, "branch", "stable"))
	}
	coord, err := ferry.NewCoordinator(release, devices, adminToken, ttl, ferry.SitePolicy{
		WaveSize: 1, OriginLimit: 1, SeedTimeout: 750 * time.Millisecond,
	}, "pilot")
	if err != nil {
		t.Fatal(err)
	}

	chunkStarted := make(chan struct{})
	waveStarted := make(chan struct{})
	finishSeed := make(chan struct{})
	finishWave := make(chan struct{})
	var seedOnce, waveOnce, finishSeedOnce, finishWaveOnce sync.Once
	handler := coord.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Throttle actual origin response writes while leaving heartbeat and LAN traffic fast.
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/origin/") {
			slow := &slowOriginWriter{ResponseWriter: w, context: r.Context()}
			switch r.Header.Get("X-WaveDepot-Agent") {
			case "branch-01":
				slow.firstWrite = func() { seedOnce.Do(func() { close(chunkStarted) }) }
				slow.resume = finishSeed
			case "branch-03":
				slow.firstWrite = func() { waveOnce.Do(func() { close(waveStarted) }) }
				slow.resume = finishWave
			}
			handler.ServeHTTP(slow, r)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { finishWaveOnce.Do(func() { close(finishWave) }) })
	t.Cleanup(func() { finishSeedOnce.Do(func() { close(finishSeed) }) })
	f := &fleet{t: t, exe: exe, release: release, address: server.URL, client: &http.Client{Timeout: 2 * time.Second}}
	f.launch("pilot", "headquarters", "pilot", filepath.Join(root, "pilot"), false, "-parallel", "4")
	f.launch("hq-stable", "headquarters", "stable", filepath.Join(root, "hq-stable"), false)
	// The normal polling interval exceeds the fast seed timeout. Both the
	// warming seed and its standby must honor the coordinator's advice.
	firstSeed := f.launch("branch-01", "branch", "stable", filepath.Join(root, "branch-01"), false, "-parallel", "4", "-poll", "1s")
	f.launch("branch-02", "branch", "stable", filepath.Join(root, "branch-02"), false, "-parallel", "4", "-poll", "1s")
	// Force origin fallback in the first wave to keep it open while checking the next wave.
	f.launch("branch-03", "branch", "stable", filepath.Join(root, "branch-03"), true, "-parallel", "3")
	f.launch("branch-04", "branch", "stable", filepath.Join(root, "branch-04"), false)
	for _, id := range []string{"hq-stable", "branch-01", "branch-02", "branch-03", "branch-04"} {
		f.wait(id, "waiting")
	}
	f.wait("pilot", "staged")
	f.promote()

	waitForSignal(t, chunkStarted, "cold seed to start reading the throttled link")
	branch := siteByName(t, f.status(), "branch")
	if branch.Seed != "branch-01" || branch.Wave != 0 || branch.SeedReady || branch.Queued != 3 {
		t.Fatalf("the cold site granted work outside its initial seed: %+v", branch)
	}
	checkQueuedOrigin(t, f, manifest, "branch-02")
	// Leave the live seed blocked on the same chunk past its heartbeat TTL.
	// A slow response must not cause the coordinator to elect another seed.
	time.Sleep(ttl + 250*time.Millisecond)
	slow := f.status()
	branch = siteByName(t, slow, "branch")
	if branch.Seed != "branch-01" || !branch.SeedOnline || branch.OriginInFlight != 1 || branch.Queued != 3 {
		t.Fatalf("a live seed lost its assignment during a slow transfer: %+v", branch)
	}
	firstSeed.stop()
	failedAt := time.Now()
	eventual(t, "the offline seed to be replaced", func() bool {
		site := siteByName(t, f.status(), "branch")
		return site.Seed == "branch-02" && site.OriginInFlight > 0
	})
	recovery := time.Since(failedAt)
	hq := f.wait("hq-stable", "staged")
	if hq.OriginBytes != 0 || hq.PeerBytes != manifest.Size {
		t.Fatalf("the warm site fetched from the origin: %+v", hq)
	}
	headquarters := siteByName(t, f.status(), "headquarters")
	if headquarters.Seed != "pilot" || !headquarters.SeedReady {
		t.Fatalf("the warm site did not retain its staged pilot: %+v", headquarters)
	}

	waitForSignal(t, waveStarted, "first stable wave to start")
	branch = siteByName(t, f.status(), "branch")
	if branch.Seed != "branch-02" || !branch.SeedReady || branch.Wave != 1 || branch.Queued != 1 {
		t.Fatalf("the cold site did not hold its second wave: %+v", branch)
	}
	checkQueuedOrigin(t, f, manifest, "branch-04")
	finishWaveOnce.Do(func() { close(finishWave) })

	last := f.wait("branch-04", "staged")
	if last.PeerBytes != manifest.Size || last.OriginBytes != 0 {
		t.Fatalf("the second wave did not use its recovered seed: %+v", last)
	}
	status := f.status()
	branch = siteByName(t, status, "branch")
	if branch.Wave != 2 || branch.OriginPeak != 1 || branch.OriginThrottled != 0 || branch.OriginInFlight != 0 {
		t.Fatalf("did not observe bounded origin traffic in both waves: %+v", branch)
	}
	if branch.OriginBytes <= 2*manifest.Size || branch.OriginBytes > 2*manifest.Size+chunkSize {
		t.Fatalf("origin should serve the replacement, the first wave's deliberate fallback, and part of the killed seed's chunk: %+v", branch)
	}
	if headquarters.OriginPeak != 1 || headquarters.OriginBytes != manifest.Size {
		t.Fatalf("the warm site did not limit origin requests to one artifact: %+v", headquarters)
	}
	finishSeedOnce.Do(func() { close(finishSeed) })
	f.launch("branch-01", "branch", "stable", filepath.Join(root, "branch-01"), false)
	restarted := f.wait("branch-01", "staged")
	if restarted.OriginBytes != 0 || restarted.PeerBytes != manifest.Size {
		t.Fatalf("the restarted seed did not recover from its peers: %+v", restarted)
	}
	for _, id := range []string{"pilot", "hq-stable", "branch-01", "branch-02", "branch-03", "branch-04"} {
		checkArtifact(t, filepath.Join(root, id), manifest, artifact)
	}
	t.Logf("Slow origin: 64 KiB per 100 ms per stream, cap=%d. Seed failover began in %s after kill. Branch waves=%d, origin bytes=%d, cap retries=%d. Warm site origin bytes=%d.",
		branch.OriginLimit, recovery.Round(time.Millisecond), branch.Wave, branch.OriginBytes, branch.OriginThrottled, headquarters.OriginBytes)
	if recovery >= ttl {
		t.Fatalf("seed replacement took %s, expected recovery before the regular %s TTL", recovery, ttl)
	}
}

func waitForSignal(t *testing.T, signal <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-signal:
	case <-time.After(30 * time.Second):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func siteByName(t *testing.T, status ferry.Status, name string) ferry.SiteStatus {
	t.Helper()
	index := slices.IndexFunc(status.Sites, func(site ferry.SiteStatus) bool { return site.Site == name })
	if index < 0 {
		t.Fatalf("site %s missing from coordinator status", name)
	}
	return status.Sites[index]
}

func checkQueuedOrigin(t *testing.T, f *fleet, manifest ferry.Manifest, id string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/api/origin/%s/0", f.address, manifest.ID), nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+testDevice(id, "branch", "stable").Token)
	req.Header.Set("X-WaveDepot-Agent", id)
	res, err := f.client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusForbidden {
		t.Fatalf("queued agent %s reached the origin: HTTP %d", id, res.StatusCode)
	}
}

type slowOriginWriter struct {
	http.ResponseWriter
	context    context.Context
	firstWrite func()
	resume     <-chan struct{}
}

func (w *slowOriginWriter) Write(data []byte) (int, error) {
	if w.Header().Get("Content-Type") != "application/octet-stream" {
		return w.ResponseWriter.Write(data)
	}
	written := 0
	for len(data) > 0 {
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-w.context.Done():
			timer.Stop()
			return written, w.context.Err()
		case <-timer.C:
		}
		n, err := w.ResponseWriter.Write(data[:min(len(data), 64<<10)])
		written += n
		if err != nil {
			return written, err
		}
		w.ResponseWriter.(http.Flusher).Flush()
		if w.firstWrite != nil {
			w.firstWrite()
			w.firstWrite = nil
		}
		if w.resume != nil {
			select {
			case <-w.context.Done():
				return written, w.context.Err()
			case <-w.resume:
			}
			w.resume = nil
		}
		data = data[n:]
	}
	return written, nil
}
