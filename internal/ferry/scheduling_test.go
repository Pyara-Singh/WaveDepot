package ferry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestBusyOriginDoesNotBlockPeers(t *testing.T) {
	c := testCoordinator(t)
	var originRequests atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originRequests.Add(1)
		http.Error(w, "unexpected origin request", http.StatusTooManyRequests)
	}))
	defer origin.Close()
	a, err := NewAgent(AgentConfig{ID: "pilot", Site: "lab", Ring: "pilot", Port: 8080, AgentToken: fixtureToken("pilot"),
		Coordinator: origin.URL, DataDir: t.TempDir(), Parallel: 3, Poll: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.activate(ctx, c.manifest); err != nil {
		t.Fatal(err)
	}
	if err := a.download(ctx, a.current, []int{0}, nil, 0); !errors.Is(err, errNoOriginSlot) {
		t.Fatalf("expected to wait, got %v", err)
	}
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("sample update"))
	}))
	defer peer.Close()
	peers := []Peer{{Address: peer.Listener.Addr().String(), Ready: []int{0}}}
	if err := a.download(ctx, a.current, []int{0}, peers, 0); err != nil {
		t.Fatal(err)
	}
	if originRequests.Load() != 0 || a.report.PeerBytes != c.manifest.Size || !a.current.ready[0] {
		t.Fatal("waiting for the origin must not prevent a verified peer transfer")
	}
}

func TestAgentSchedulingNegotiation(t *testing.T) {
	coord := testCoordinator(t)
	coord.policy = SitePolicy{WaveSize: 1, OriginLimit: 2, SeedTimeout: 750 * time.Millisecond}
	coord.phase = "all"
	handler := coord.Handler()
	heartbeat := func(id string, supports bool) Assignment {
		t.Helper()
		report := Report{ID: id, Site: "test-site", Ring: "stable", Port: 8080, State: "waiting"}
		if id == "pilot" {
			report.Ring = "pilot"
			report.ReleaseID = coord.manifest.ID
			report.State = "downloading"
		}
		body, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		req := httptest.NewRequest(http.MethodPost, "/api/heartbeat", bytes.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+fixtureToken(id))
		if supports {
			req.Header.Set(schedulingHeader, "1")
		}
		res := httptest.NewRecorder()
		handler.ServeHTTP(res, req)
		var a Assignment
		if res.Code != http.StatusOK || json.Unmarshal(res.Body.Bytes(), &a) != nil {
			t.Fatal(res.Body.String())
		}
		return a
	}
	legacy := heartbeat("pilot", false)
	if legacy.OriginSlots != nil || legacy.PollMillis != 0 || coord.nodes["pilot"].timeout != 0 {
		t.Fatal("legacy client received an incompatible scheduling change")
	}
	site := coord.sites["test-site"]
	for used := 0; used <= 2; used++ {
		site.inFlight = used
		a := heartbeat("pilot", true)
		if a.OriginSlots == nil || *a.OriginSlots != 2-used || a.PollMillis != 125 {
			t.Fatalf("wrong scheduling advice: %+v", a)
		}
	}
	standby := heartbeat("stable", true)
	if standby.PollMillis != 125 || standby.ReleaseID != "" {
		t.Fatal("standby must only monitor seed health")
	}
	seed := coord.nodes["pilot"]
	// Several missed heartbeats must not change the seed. The shorter
	// timeout applies only after the full grace period.
	coord.advanceSite("test-site", seed.seen.Add(600*time.Millisecond))
	if site.seed != "pilot" {
		t.Fatal("premature seed failover")
	}
	coord.advanceSite("test-site", seed.seen.Add(751*time.Millisecond))
	if site.seed != "stable" {
		t.Fatal("standby did not replace the expired seed")
	}
}

func TestStagedSeedRetainsNormalTTL(t *testing.T) {
	c := testCoordinator(t)
	c.phase = "all"
	c.policy = SitePolicy{WaveSize: 1, SeedTimeout: 750 * time.Millisecond}
	now := time.Now()
	s := &siteRollout{seed: "pilot"}
	c.sites["test-site"] = s
	pilot := Report{ID: "pilot", Site: "test-site", Ring: "pilot", State: "staged", ReleaseID: c.manifest.ID, Ready: []int{0}}
	c.nodes[pilot.ID] = session{report: pilot, seen: now}
	var assignment Assignment
	c.schedule(pilot, &assignment)
	c.advanceSite("test-site", now.Add(2*time.Second))
	if assignment.PollMillis != 0 || s.seed != pilot.ID {
		t.Fatal("staged seed lost its normal TTL")
	}
}
