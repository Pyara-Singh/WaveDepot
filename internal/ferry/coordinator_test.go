package ferry

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func testCoordinator(t *testing.T, pilots ...string) *Coordinator {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "update.bin")
	if err := os.WriteFile(source, []byte("sample update"), 0o600); err != nil {
		t.Fatal(err)
	}
	release := filepath.Join(root, "release")
	if _, err := Publish(source, release, MinChunkSize); err != nil {
		t.Fatal(err)
	}
	coord, err := NewCoordinator(release, "agent-token", "admin-token", time.Minute, pilots...)
	if err != nil {
		t.Fatal(err)
	}
	return coord
}

func coordinatorRequest(handler http.Handler, method, path, token string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, req)
	return response
}

func reportTestAgent(t *testing.T, handler http.Handler, report Report) {
	t.Helper()
	report.Site, report.Port = "test-site", 8090
	body, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	res := coordinatorRequest(handler, http.MethodPost, "/api/heartbeat", "agent-token", body)
	if res.Code != http.StatusOK {
		t.Fatalf("heartbeat for %s: %d %s", report.ID, res.Code, res.Body.String())
	}
}

func TestPromotionRequiresStagedOnlinePilots(t *testing.T) {
	coord := testCoordinator(t, "pilot-1", "pilot-2")
	handler := coord.Handler()
	current := Report{ID: "pilot-1", Ring: "pilot", ReleaseID: coord.manifest.ID, State: "staged", Ready: []int{0}}
	expectPromotion := func(code int) {
		t.Helper()
		res := coordinatorRequest(handler, http.MethodPost, "/api/promote", "admin-token", nil)
		if res.Code != code {
			t.Fatalf("promote got %d, want %d: %s", res.Code, code, res.Body)
		}
	}
	expectPromotion(http.StatusConflict)
	reportTestAgent(t, handler, current)
	expectPromotion(http.StatusConflict)

	second := current
	second.ID, second.State = "pilot-2", "downloading"
	reportTestAgent(t, handler, second)
	expectPromotion(http.StatusConflict)

	second.State = "staged"
	reportTestAgent(t, handler, second)
	stale := coord.nodes[second.ID]
	stale.seen = time.Now().Add(-2 * coord.peerTTL)
	coord.nodes[second.ID] = stale
	expectPromotion(http.StatusConflict)

	if _, err := os.Stat(filepath.Join(coord.releaseDir, "phase")); !os.IsNotExist(err) {
		t.Fatalf("a blocked promotion must leave the phase file absent: %v", err)
	}
	reportTestAgent(t, handler, second)
	status := coordinatorRequest(handler, http.MethodGet, "/api/status", "admin-token", nil)
	var snapshot Status
	if err := json.Unmarshal(status.Body.Bytes(), &snapshot); err != nil {
		t.Fatal(err)
	}
	if got, want := snapshot.Promotion, (PromotionReadiness{Allowed: true, Staged: 2, Pilots: 2}); got != want {
		t.Fatalf("unexpected promotion readiness: got %+v, want %+v", got, want)
	}
	expectPromotion(http.StatusOK)
	coord.nodes[second.ID] = stale
	expectPromotion(http.StatusOK) // Retrying an already completed promotion is safe.
}

func TestHealthRequiresReadableOriginAndExpectedFleet(t *testing.T) {
	coord := testCoordinator(t)
	handler := coord.Handler()
	health := coord.HealthHandler("pilot", "stable")
	expectHealth := func(code int) {
		t.Helper()
		res := coordinatorRequest(health, http.MethodGet, "/healthz", "", nil)
		if res.Code != code {
			t.Fatalf("health got %d, want %d: %s", res.Code, code, res.Body)
		}
	}
	expectHealth(http.StatusServiceUnavailable)
	if res := coordinatorRequest(handler, http.MethodGet, "/healthz", "", nil); res.Code != http.StatusOK {
		t.Fatal("a standalone coordinator should be ready to receive its first agent")
	}
	pilot := Report{ID: "pilot", Ring: "pilot", State: "waiting"}
	stable := Report{ID: "stable", Ring: "stable", State: "waiting"}
	reportTestAgent(t, handler, stable)
	reportTestAgent(t, handler, pilot)
	expectHealth(http.StatusServiceUnavailable)
	pilot.ReleaseID, pilot.State = coord.manifest.ID, "downloading"
	reportTestAgent(t, handler, pilot)
	expectHealth(http.StatusOK)
	pilot.State = "retrying"
	reportTestAgent(t, handler, pilot)
	expectHealth(http.StatusServiceUnavailable)
	pilot.State = "downloading"
	reportTestAgent(t, handler, pilot)
	stale := coord.nodes[stable.ID]
	stale.seen = time.Now().Add(-2 * coord.peerTTL)
	coord.nodes[stable.ID] = stale
	expectHealth(http.StatusServiceUnavailable)
	reportTestAgent(t, handler, stable)
	expectHealth(http.StatusOK)

	if err := os.Remove(filepath.Join(coord.releaseDir, "payload")); err != nil {
		t.Fatal(err)
	}
	expectHealth(http.StatusServiceUnavailable)
}

func TestOriginCapIsIndependentPerSiteAndReleasesOnDisconnect(t *testing.T) {
	coord := testCoordinator(t)
	coord.policy.OriginLimit = 1
	for _, site := range []string{"east", "west"} {
		coord.sites[site] = &siteRollout{}
		coord.nodes[site] = session{report: Report{Site: site, Ring: "pilot"}, seen: time.Now()}
	}
	handler := coord.Handler()
	request := func(ctx context.Context, site string) *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/api/origin/"+coord.manifest.ID+"/0", nil).WithContext(ctx)
		req.Header.Set("Authorization", "Bearer agent-token")
		req.Header.Set("X-PatchFerry-Agent", site)
		return req
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	blocking := &blockedResponse{httptest.NewRecorder(), ctx, make(chan struct{})}
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		handler.ServeHTTP(blocking, request(ctx, "east"))
	}()
	select {
	case <-blocking.started:
	case <-time.After(3 * time.Second):
		t.Fatal("east origin download did not start")
	}
	check := func(site string, code int) *httptest.ResponseRecorder {
		t.Helper()
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request(context.Background(), site))
		if response.Code != code {
			t.Fatalf("%s got HTTP %d, want %d: %s", site, response.Code, code, response.Body)
		}
		return response
	}
	rejected := check("east", http.StatusTooManyRequests)
	if rejected.Header().Get("Retry-After") != "1" {
		t.Fatal("origin cap response did not signal retry")
	}
	check("west", http.StatusOK)
	cancel()
	select {
	case <-returned:
	case <-time.After(3 * time.Second):
		t.Fatal("origin request did not release its slot after cancellation")
	}
	check("east", http.StatusOK)
}

type blockedResponse struct {
	*httptest.ResponseRecorder
	ctx     context.Context
	started chan struct{}
}

func (w *blockedResponse) Write(_ []byte) (int, error) {
	close(w.started)
	<-w.ctx.Done()
	return 0, w.ctx.Err()
}
