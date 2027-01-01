package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"wavedepot/internal/ferry"
)

const testAdminToken = "operator-test-secret-kept-server-side"

type demoFixture struct {
	manager  *demoManager
	server   *httptest.Server
	artifact []byte
}

func newDemoFixture(t *testing.T, limits demoLimits) demoFixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "synthetic-update.bin")
	artifact := bytes.Repeat([]byte("verified fixture"), 16385)
	if err := os.WriteFile(source, artifact, 0600); err != nil {
		t.Fatal(err)
	}
	operator, err := startFleet(context.Background(), root, source, testAdminToken)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(operator.close)
	manager := newDemoManager(context.Background(), root, source, limits)
	t.Cleanup(manager.close)
	server := httptest.NewTLSServer(publicHandler(operator, manager))
	t.Cleanup(server.Close)
	return demoFixture{manager, server, artifact}
}

func (f demoFixture) uninitializedClient() *http.Client {
	jar, _ := cookiejar.New(nil)
	return &http.Client{Transport: f.server.Client().Transport, Jar: jar, Timeout: 4 * time.Second}
}

func (f demoFixture) client(t *testing.T) *http.Client {
	t.Helper()
	client := f.uninitializedClient()
	f.check(t, client, "GET", "/api/demo", "", 200)
	return client
}

func (f demoFixture) request(client *http.Client, method, path, token string) (int, []byte, http.Header, error) {
	req, err := http.NewRequest(method, f.server.URL+path, nil)
	if err != nil {
		return 0, nil, nil, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := client.Do(req)
	if err != nil {
		return 0, nil, nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	return res.StatusCode, body, res.Header, err
}

func (f demoFixture) check(t *testing.T, client *http.Client, method, path, token string, want int) ([]byte, http.Header) {
	t.Helper()
	code, body, headers, err := f.request(client, method, path, token)
	if err != nil || code != want {
		t.Fatalf("%s %s: got %d, want %d, body=%s, err=%v", method, path, code, want, body, err)
	}
	return body, headers
}

func (f demoFixture) state(t *testing.T, client *http.Client) demoSnapshot {
	t.Helper()
	body, _ := f.check(t, client, "GET", "/api/demo", "", 200)
	var state demoSnapshot
	if err := json.Unmarshal(body, &state); err != nil {
		t.Fatal(err)
	}
	return state
}

func (f demoFixture) waitFor(t *testing.T, client *http.Client, done func(demoSnapshot) bool) demoSnapshot {
	t.Helper()
	for end := time.Now().Add(12 * time.Second); time.Now().Before(end); time.Sleep(280 * time.Millisecond) {
		state := f.state(t, client)
		if done(state) {
			return state
		}
	}
	t.Fatal("demo did not reach the requested rollout state")
	return demoSnapshot{}
}

func (f demoFixture) cookie(client *http.Client) *http.Cookie {
	u, _ := url.Parse(f.server.URL + "/api/demo")
	for _, cookie := range client.Jar.Cookies(u) {
		if cookie.Name == demoCookie {
			return cookie
		}
	}
	return nil
}

func (f demoFixture) run(client *http.Client) *demoRun {
	id := f.cookie(client).Value
	f.manager.mu.Lock()
	defer f.manager.mu.Unlock()
	return f.manager.sessions[id]
}

func TestVisitorDemoIsolatedRolloutAndRepeat(t *testing.T) {
	fixture := newDemoFixture(t, demoDefaults)
	a, b, stranger := fixture.uninitializedClient(), fixture.client(t), fixture.client(t)
	for _, route := range []struct {
		method, path string
		code         int
	}{
		{"GET", "/api/status", 401},
		{"POST", "/api/promote", 401},
		{"POST", "/api/heartbeat", 404},
		{"GET", "/api/origin/release/0", 404},
		{"GET", "/chunks/release/0", 404},
		{"POST", "/api/demo/promote", 410},
	} {
		fixture.check(t, stranger, route.method, route.path, "", route.code)
	}
	fixture.check(t, a, "POST", "/api/demo", "", http.StatusPreconditionRequired)
	_, headers := fixture.check(t, a, "GET", "/api/demo", "", 200)
	body, _ := fixture.check(t, a, "POST", "/api/demo", "", 200)
	cookie := headers.Get("Set-Cookie")
	for _, attribute := range []string{"HttpOnly", "Secure", "SameSite=Strict", "Path=/api/demo"} {
		if !strings.Contains(cookie, attribute) {
			t.Fatalf("missing demo cookie attribute %s", attribute)
		}
	}
	if bytes.Contains(body, []byte(testAdminToken)) || bytes.Contains(body, []byte(fixture.run(a).fleet.admin)) ||
		bytes.Contains(body, []byte(fixture.cookie(a).Value)) || bytes.Contains(body, []byte("127.0.0.1")) {
		t.Fatal("demo response exposed a private credential or network address")
	}
	fixture.check(t, b, "POST", "/api/demo", "", 200)
	if fixture.cookie(a).Value == fixture.cookie(b).Value || fixture.run(a).fleet.root == fixture.run(b).fleet.root {
		t.Fatal("visitor runs shared a capability or data directory")
	}
	fixture.check(t, a, "GET", "/api/status", fixture.cookie(a).Value, 401)
	fixture.check(t, a, "POST", "/api/promote", fixture.cookie(a).Value, 401)
	if fixture.state(t, stranger).Active {
		t.Fatal("a browser without a session could see a visitor's fleet")
	}
	aPilot := fixture.waitFor(t, a, func(s demoSnapshot) bool {
		return s.Phase == "pilot" && len(s.Nodes) == len(fleetIDs) && s.Promotion.Allowed
	})
	if aPilot.OriginBytes != int64(len(fixture.artifact)) {
		t.Fatalf("pilot origin bytes: %d", aPilot.OriginBytes)
	}
	for _, node := range aPilot.Nodes {
		if node.Ring == "stable" && (node.Ready != 0 || node.State != "waiting") {
			t.Fatalf("stable agent received the release before promotion: %+v", node)
		}
	}
	fixture.check(t, a, "POST", "/api/demo/promote", "", 200)
	all := fixture.waitFor(t, a, func(s demoSnapshot) bool {
		if s.Phase != "all" || len(s.Nodes) != len(fleetIDs) {
			return false
		}
		for _, node := range s.Nodes {
			if node.State != "staged" {
				return false
			}
		}
		return true
	})
	aRun := fixture.run(a)
	for _, node := range all.Nodes {
		wantPeer := all.Release.Size
		if node.ID == fleetIDs[0] || node.ID == fleetIDs[3] {
			wantPeer = 0
		}
		if node.Ready != all.ChunkCount || node.PeerBytes != wantPeer {
			t.Fatalf("unexpected verified or peer totals: %+v", node)
		}
		path := filepath.Join(aRun.fleet.root, node.ID, "staged", all.Release.ID, all.Release.Name)
		staged, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(staged, fixture.artifact) {
			t.Fatalf("different staged bytes for %s: %v", node.ID, err)
		}
	}
	if all.OriginBytes != 2*all.Release.Size || fixture.state(t, b).Phase != "pilot" {
		t.Fatal("unexpected origin delivery or another visitor was promoted")
	}
	if len(all.Sites) != 2 || all.Sites[0].Seed != fleetIDs[0] || all.Sites[1].Seed != fleetIDs[3] {
		t.Fatalf("unexpected site seed assignments: %+v", all.Sites)
	}
	for _, site := range all.Sites {
		if site.WaveSize != 1 || site.OriginLimit != 1 || site.OriginPeak != 1 || site.OriginBytes != all.Release.Size {
			t.Fatalf("unexpected site wave or origin stats: %+v", site)
		}
	}
	body, _ = fixture.check(t, stranger, "GET", "/api/status", testAdminToken, 200)
	var operator ferry.Status
	if err := json.Unmarshal(body, &operator); err != nil || operator.Phase != "pilot" {
		t.Fatalf("operator mode changed after guest promotion: %s (%v)", body, err)
	}

	previous := fixture.cookie(a).Value
	fixture.check(t, a, "POST", "/api/demo", "", 200)
	if fixture.cookie(a).Value != previous || fixture.run(a) != aRun {
		t.Fatal("retrying an active launch replaced its run")
	}
	fixture.check(t, a, "DELETE", "/api/demo", "", 204)
	if _, err := os.Stat(aRun.fleet.root); !os.IsNotExist(err) {
		t.Fatalf("ended run files were retained: %v", err)
	}
	fixture.check(t, a, "POST", "/api/demo", "", 200)
	if fixture.run(a) == aRun || fixture.state(t, a).Phase != "pilot" {
		t.Fatal("repeating the demo did not create a fresh pilot rollout")
	}
}

func TestDemoConcurrencyAndRateLimits(t *testing.T) {
	limits := demoDefaults
	limits.clientStartsPerMinute = 3
	fixture := newDemoFixture(t, limits)
	type result struct {
		client *http.Client
		code   int
		err    error
	}
	replies := make(chan result, 5)
	for range 5 {
		go func(client *http.Client) {
			code, _, _, err := fixture.request(client, "POST", "/api/demo", "")
			replies <- result{client, code, err}
		}(fixture.client(t))
	}
	var active []*http.Client
	for range 5 {
		res := <-replies
		if res.err != nil {
			t.Fatal(res.err)
		}
		switch res.code {
		case 200:
			active = append(active, res.client)
		case 503:
		default:
			t.Fatalf("unexpected concurrent launch status %d", res.code)
		}
	}
	if len(active) != limits.maxFleets {
		t.Fatalf("active fleets: got %d want %d", len(active), limits.maxFleets)
	}
	fixture.check(t, active[0], "DELETE", "/api/demo", "", 204)
	replacement := fixture.client(t)
	fixture.check(t, replacement, "POST", "/api/demo", "", 200)
	fixture.check(t, replacement, "DELETE", "/api/demo", "", 204)
	_, headers := fixture.check(t, replacement, "POST", "/api/demo", "", 429)
	if headers.Get("Retry-After") == "" {
		t.Fatal("rate limit did not send a retry interval")
	}
}

func TestConcurrentLaunchesReuseOneBrowserSlot(t *testing.T) {
	fixture := newDemoFixture(t, demoDefaults)
	browser := fixture.client(t)
	started, proceed := make(chan struct{}), make(chan struct{})
	fixture.manager.start = func(ctx context.Context, base, source, admin string) (*fleet, error) {
		close(started)
		<-proceed
		return startFleet(ctx, base, source, admin)
	}
	type reply struct {
		code int
		err  error
	}
	replies := make(chan reply, 5)
	for range cap(replies) {
		go func() {
			code, _, _, err := fixture.request(browser, "POST", "/api/demo", "")
			replies <- reply{code, err}
		}()
	}
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		close(proceed)
		t.Fatal("first launch did not start")
	}
	close(proceed)
	for range cap(replies) {
		result := <-replies
		if result.err != nil || result.code != 200 {
			t.Fatalf("same-browser launch returned %+v", result)
		}
	}
	fixture.manager.mu.Lock()
	defer fixture.manager.mu.Unlock()
	if fixture.manager.active != 1 || fixture.manager.starts != 1 || len(fixture.manager.sessions) != 1 {
		t.Fatal("concurrent launches allocated more than one browser slot")
	}
}

func TestDemoExpiryCleanupAndFailures(t *testing.T) {
	for _, expiry := range []string{"idle", "absolute"} {
		t.Run(expiry, func(t *testing.T) {
			limits := demoDefaults
			limits.sweep = 12 * time.Millisecond
			fixture := newDemoFixture(t, limits)
			browser := fixture.client(t)
			fixture.check(t, browser, "POST", "/api/demo", "", 200)
			run := fixture.run(browser)
			fixture.manager.mu.Lock()
			if expiry == "idle" {
				run.lastSeen = time.Now().Add(-2 * limits.idle)
			} else {
				run.expires = time.Now().Add(-time.Second)
			}
			fixture.manager.mu.Unlock()
			fixture.check(t, browser, "POST", "/api/demo/promote", "", 410)
			for end := time.Now().Add(3 * time.Second); ; time.Sleep(15 * time.Millisecond) {
				if _, err := os.Stat(run.fleet.root); os.IsNotExist(err) {
					break
				}
				if time.Now().After(end) {
					t.Fatal("expired run files were not cleaned up")
				}
			}
		})
	}

	t.Run("start rejects cross origin and recovers from a failed fleet", func(t *testing.T) {
		limits := demoDefaults
		limits.sweep = time.Hour
		fixture := newDemoFixture(t, limits)
		browser := fixture.client(t)
		request, _ := http.NewRequest("POST", fixture.server.URL+"/api/demo", nil)
		request.Header.Set("Origin", "https://other.example")
		res, err := browser.Do(request)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 403 {
			t.Fatalf("cross-origin launch got %d", res.StatusCode)
		}
		fixture.manager.start = func(context.Context, string, string, string) (*fleet, error) {
			return nil, errors.New("private internal failure")
		}
		body, _ := fixture.check(t, browser, "POST", "/api/demo", "", 503)
		if bytes.Contains(body, []byte("private internal failure")) {
			t.Fatal("internal failure leaked into the public response")
		}
		fixture.manager.start = startFleet
		fixture.check(t, browser, "POST", "/api/demo", "", 200)
		run := fixture.run(browser)
		run.fleet.cancel()
		fixture.check(t, browser, "GET", "/api/demo", "", 410)
		if _, err := os.Stat(run.fleet.root); !os.IsNotExist(err) {
			t.Fatalf("failed run files were retained: %v", err)
		}
		fixture.check(t, browser, "POST", "/api/demo", "", 200)
	})

	t.Run("corrupt visitor origin fails only its own run", func(t *testing.T) {
		fixture := newDemoFixture(t, demoDefaults)
		browser, other := fixture.client(t), fixture.client(t)
		fixture.check(t, browser, "POST", "/api/demo", "", 200)
		fixture.check(t, other, "POST", "/api/demo", "", 200)
		run := fixture.run(browser)
		payload := filepath.Join(run.fleet.root, "release", "payload")
		if err := os.WriteFile(payload, make([]byte, len(fixture.artifact)), 0o600); err != nil {
			t.Fatal(err)
		}
		future := time.Now().Add(time.Second)
		if err := os.Chtimes(payload, future, future); err != nil {
			t.Fatal(err)
		}
		fixture.check(t, browser, "GET", "/api/demo", "", 410)
		if _, err := os.Stat(run.fleet.root); !os.IsNotExist(err) {
			t.Fatalf("corrupt visitor fleet files were retained: %v", err)
		}
		if fixture.state(t, browser).Active || !fixture.state(t, other).Active {
			t.Fatal("origin failure affected the wrong visitor session")
		}
		fixture.check(t, browser, "POST", "/api/demo", "", 200)
	})
}
