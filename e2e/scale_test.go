package e2e

import (
	"context"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"wavedepot/internal/ferry"
)

// Each agent has its own HTTP listener and disk state. Recreate all the
// agents between releases, preserving only their per-device data directories.
func TestReleaseReuseAtScale(t *testing.T) {
	count := 4
	if raw := os.Getenv("WAVEDEPOT_SCALE_AGENTS"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 2 || n > 500 {
			t.Fatal("WAVEDEPOT_SCALE_AGENTS must be between 2 and 500")
		}
		count = n
	}
	root := t.TempDir()
	devices := []ferry.Device{testDevice("pilot", "lab", "pilot")}
	for i := 1; i < count; i++ {
		devices = append(devices, testDevice(fmt.Sprintf("lab-%03d", i), "lab", "stable"))
	}
	payload := make([]byte, 10*ferry.MinChunkSize)
	_, _ = rand.New(rand.NewSource(42)).Read(payload)
	if !t.Run("cold", func(t *testing.T) {
		runRelease(t, root, devices, payload, "v1", int64(len(payload)))
	}) {
		return
	}
	// Replace one full chunk. Keep nine fixed-size chunks byte-identical.
	_, _ = rand.New(rand.NewSource(43)).Read(payload[4*ferry.MinChunkSize : 5*ferry.MinChunkSize])
	t.Run("incremental", func(t *testing.T) {
		runRelease(t, root, devices, payload, "v2", ferry.MinChunkSize)
	})
}

func runRelease(t *testing.T, root string, devices []ferry.Device, payload []byte, version string, newBytes int64) {
	source := filepath.Join(root, "update.bin")
	if err := os.WriteFile(source, payload, 0600); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(root, version)
	manifest, err := ferry.Publish(source, release, ferry.MinChunkSize)
	if err != nil {
		t.Fatal(err)
	}
	policy := ferry.SitePolicy{WaveSize: 25, OriginLimit: 1, SeedTimeout: 750 * time.Millisecond}
	coord, err := ferry.NewCoordinator(release, devices, adminToken, 30*time.Second, policy)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(coord.Handler())
	defer server.Close()
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = len(devices)
	transport.MaxIdleConns = len(devices)
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 15 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	var workers sync.WaitGroup
	var peers []*httptest.Server
	defer func() {
		cancel()
		workers.Wait()
		for _, peer := range peers {
			peer.Close()
		}
	}()
	start := time.Now()
	for _, device := range devices {
		peer := httptest.NewUnstartedServer(nil)
		agent, err := ferry.NewAgent(ferry.AgentConfig{
			ID: device.ID, Site: device.Site, Ring: device.Ring, AgentToken: device.Token,
			Coordinator: server.URL, Port: peer.Listener.Addr().(*net.TCPAddr).Port,
			DataDir: filepath.Join(root, device.ID), Parallel: 4, Poll: 500 * time.Millisecond, Client: client,
		})
		if err != nil {
			peer.Listener.Close()
			t.Fatal(err)
		}
		peer.Config.Handler = agent.Handler()
		peer.Start()
		peers = append(peers, peer)
		workers.Add(1)
		go func() { defer workers.Done(); agent.Run(ctx) }()
	}
	f := fleet{t: t, address: server.URL, client: client}
	var status ferry.Status
	promoted := false
	for {
		status = coord.Snapshot()
		staged := 0
		for _, node := range status.Nodes {
			if node.Online && node.State == "staged" && node.Ready == len(manifest.Chunks) {
				staged++
			}
		}
		if !promoted && len(status.Nodes) == len(devices) && status.Promotion.Allowed {
			if staged != 1 {
				t.Fatalf("%d staged before promotion", staged)
			}
			f.check(http.MethodPost, "/api/promote", adminToken, nil, http.StatusOK)
			promoted = true
		}
		if promoted && staged == len(devices) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("%s: timed out at %d/%d staged", version, staged, len(devices))
		case <-time.After(50 * time.Millisecond):
		}
	}
	elapsed := time.Since(start)
	var peerBytes, cacheBytes, failures int64
	for _, node := range status.Nodes {
		checkArtifact(t, filepath.Join(root, node.ID), manifest, payload)
		peerBytes += node.PeerBytes
		cacheBytes += node.CacheBytes
		failures += node.PeerFailures
		if node.CacheBytes != manifest.Size-newBytes || node.OriginBytes+node.PeerBytes != newBytes {
			t.Fatalf("incorrect reuse for %+v", node)
		}
	}
	site := siteByName(t, status, "lab")
	direct := int64(len(devices)) * manifest.Size
	t.Logf("%s: agents=%d verified=%d elapsed=%s direct_baseline=%d origin=%d peer=%d cache=%d origin_reduction=%.2f%% peak=%d throttled=%d peer_failures=%d waves=%d",
		version, len(devices), len(status.Nodes), elapsed.Round(time.Millisecond), direct, status.OriginBytes, peerBytes, cacheBytes, 100*(1-float64(status.OriginBytes)/float64(direct)), site.OriginPeak, site.OriginThrottled, failures, site.Wave)
	if status.OriginBytes != newBytes || site.OriginPeak != 1 || site.OriginThrottled != 0 || failures != 0 ||
		peerBytes+cacheBytes+status.OriginBytes != direct || site.Wave != (len(devices)-1+policy.WaveSize-1)/policy.WaveSize {
		t.Fatal("unexpected origin, peer, cache or wave totals")
	}
}
