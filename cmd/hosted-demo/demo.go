package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"wavedepot/internal/ferry"
)

const demoCookie = "wavedepot_demo"

type demoLimits struct {
	maxFleets, startsPerMinute, clientStartsPerMinute int
	lifetime, idle, stageTimeout, sweep               time.Duration
}

var demoDefaults = demoLimits{
	maxFleets: 2, startsPerMinute: 10, clientStartsPerMinute: 4,
	lifetime: 5 * time.Minute, idle: 50 * time.Second, stageTimeout: 75 * time.Second, sweep: time.Second,
}

type demoManager struct {
	ctx      context.Context
	cancel   context.CancelFunc
	root     string
	source   string
	limits   demoLimits
	start    func(context.Context, string, string, string) (*fleet, error)
	janitor  chan struct{}
	runs     sync.WaitGroup
	mu       sync.Mutex
	closed   bool
	active   int
	sessions map[string]*demoRun
	launches map[string]chan struct{}
	starts   int
	byClient map[string]int
	window   time.Time
}

type demoRun struct {
	fleet      *fleet
	expires    time.Time
	lastSeen   time.Time // guarded by demoManager.mu
	rateWindow time.Time // guarded by demoManager.mu
	requests   int       // guarded by demoManager.mu
	mu         sync.Mutex
	closed     bool
	phaseSince time.Time
}

type demoSnapshot struct {
	ferry.Status
	Active         bool      `json:"active"`
	ExpectedAgents int       `json:"expected_agents"`
	ExpectedPilots int       `json:"expected_pilots"`
	ExpiresAt      time.Time `json:"expires_at"`
	SecondsLeft    int       `json:"seconds_left"`
}

func newDemoManager(parent context.Context, root, source string, limits demoLimits) *demoManager {
	ctx, cancel := context.WithCancel(parent)
	m := &demoManager{
		ctx: ctx, cancel: cancel, root: root, source: source, limits: limits, start: startFleet,
		janitor: make(chan struct{}), sessions: make(map[string]*demoRun),
		launches: make(map[string]chan struct{}), byClient: make(map[string]int),
	}
	go m.sweep()
	return m
}

func (m *demoManager) register(mux *http.ServeMux) {
	mux.HandleFunc("GET /api/demo", m.status)
	mux.HandleFunc("POST /api/demo", sameOrigin(m.launch))
	mux.HandleFunc("POST /api/demo/promote", sameOrigin(m.promote))
	mux.HandleFunc("DELETE /api/demo", sameOrigin(m.end))
}

func sameOrigin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		site := r.Header.Get("Sec-Fetch-Site")
		if site == "cross-site" || site == "same-site" {
			demoError(w, http.StatusForbidden, "Open the demo directly in WaveDepot.")
			return
		}
		if raw := r.Header.Get("Origin"); raw != "" {
			origin, err := url.Parse(raw)
			if err != nil || (origin.Scheme != "http" && origin.Scheme != "https") || origin.Host != r.Host {
				demoError(w, http.StatusForbidden, "Open the demo directly in WaveDepot.")
				return
			}
		}
		next(w, r)
	}
}

func clientHost(address string) string {
	host, _, err := net.SplitHostPort(address)
	if err == nil {
		return host
	}
	return address
}

func cookieID(r *http.Request) string {
	cookie, err := r.Cookie(demoCookie)
	if err != nil || len(cookie.Value) != 64 {
		return ""
	}
	if _, err := hex.DecodeString(cookie.Value); err != nil {
		return ""
	}
	return cookie.Value
}

func writeCookie(w http.ResponseWriter, r *http.Request, value string) {
	host := clientHost(r.Host)
	ip := net.ParseIP(host)
	local := host == "localhost" || (ip != nil && ip.IsLoopback())
	cookie := &http.Cookie{
		Name: demoCookie, Value: value, Path: "/api/demo", HttpOnly: true,
		SameSite: http.SameSiteStrictMode, Secure: r.TLS != nil || !local,
	}
	http.SetCookie(w, cookie)
}

func demoJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(value)
}

func demoError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Cache-Control", "no-store")
	http.Error(w, message, status)
}

func (d *demoRun) expired(now time.Time, idle time.Duration) bool {
	return !now.Before(d.expires) || now.Sub(d.lastSeen) >= idle
}

func (m *demoManager) lookup(id string) (*demoRun, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	run := m.sessions[id]
	now := time.Now()
	if run == nil || run.expired(now, m.limits.idle) {
		return nil, false
	}
	return run.touch(now)
}

// The caller holds the manager mutex.
func (run *demoRun) touch(now time.Time) (*demoRun, bool) {
	if now.Sub(run.rateWindow) >= 10*time.Second {
		run.rateWindow, run.requests = now, 0
	}
	if run.requests >= 40 {
		return nil, true
	}
	run.requests++
	run.lastSeen = now
	return run, false
}

type launchReservation struct {
	run           *demoRun
	pending       chan struct{}
	owner         bool
	status, retry int
}

func (m *demoManager) reserve(id, client string) launchReservation {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	if run := m.sessions[id]; run != nil && !run.expired(now, m.limits.idle) {
		if run, limited := run.touch(now); !limited {
			return launchReservation{run: run}
		}
		return launchReservation{status: http.StatusTooManyRequests, retry: 10}
	}
	if pending := m.launches[id]; pending != nil {
		return launchReservation{pending: pending}
	}
	if m.sessions[id] != nil {
		return launchReservation{status: http.StatusServiceUnavailable, retry: 1}
	}
	if m.closed || m.active >= m.limits.maxFleets {
		return launchReservation{status: http.StatusServiceUnavailable, retry: 10}
	}
	if now.Sub(m.window) >= time.Minute {
		m.window, m.starts = now, 0
		clear(m.byClient)
	}
	if m.starts >= m.limits.startsPerMinute || m.byClient[client] >= m.limits.clientStartsPerMinute {
		return launchReservation{status: http.StatusTooManyRequests, retry: 1 + int(time.Minute.Seconds()-now.Sub(m.window).Seconds())}
	}
	m.active++
	m.starts++
	m.byClient[client]++
	m.runs.Add(1)
	pending := make(chan struct{})
	m.launches[id] = pending
	return launchReservation{pending: pending, owner: true}
}

func (m *demoManager) releaseSlot() {
	m.mu.Lock()
	m.active--
	m.mu.Unlock()
	m.runs.Done()
}

func (m *demoManager) launch(w http.ResponseWriter, r *http.Request) {
	id := cookieID(r)
	if id == "" {
		demoError(w, http.StatusPreconditionRequired, "Allow cookies and reload to start the interactive demo.")
		return
	}
	// Use the socket address for throttling. Client-supplied forwarding headers
	// cannot create new rate-limit buckets.
	reservation := m.reserve(id, clientHost(r.RemoteAddr))
	if reservation.status != 0 {
		w.Header().Set("Retry-After", strconv.Itoa(reservation.retry))
		if reservation.status == http.StatusTooManyRequests {
			demoError(w, reservation.status, "Too many demo requests. Try again shortly.")
		} else {
			demoError(w, reservation.status, "Demo capacity is temporarily busy. Try again shortly.")
		}
		return
	}
	if reservation.run != nil {
		m.writeStatus(w, id, reservation.run)
		return
	}
	if !reservation.owner {
		select {
		case <-r.Context().Done():
			return
		case <-reservation.pending:
		}
		if run, limited := m.lookup(id); limited {
			w.Header().Set("Retry-After", "10")
			demoError(w, http.StatusTooManyRequests, "Too many demo requests. Try again shortly.")
		} else if run != nil {
			m.writeStatus(w, id, run)
		} else {
			demoError(w, http.StatusServiceUnavailable, "The demo could not start. Try again.")
		}
		return
	}
	defer func() {
		m.mu.Lock()
		delete(m.launches, id)
		close(reservation.pending)
		m.mu.Unlock()
	}()
	admin, err := randomID()
	if err != nil {
		m.releaseSlot()
		demoError(w, http.StatusServiceUnavailable, "The demo could not start. Try again.")
		return
	}
	fleet, err := m.start(m.ctx, m.root, m.source, admin)
	if err != nil {
		log.Printf("could not start visitor fleet: %v", err)
		m.releaseSlot()
		demoError(w, http.StatusServiceUnavailable, "The demo could not start. Try again.")
		return
	}
	now := time.Now()
	run := &demoRun{fleet: fleet, expires: now.Add(m.limits.lifetime), lastSeen: now, phaseSince: now}
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		m.dispose(run)
		demoError(w, http.StatusServiceUnavailable, "The demo service is restarting. Try again shortly.")
		return
	}
	m.sessions[id] = run
	m.mu.Unlock()
	m.writeStatus(w, id, run)
}

func (m *demoManager) status(w http.ResponseWriter, r *http.Request) {
	id := cookieID(r)
	if id == "" {
		var err error
		id, err = randomID()
		if err != nil {
			demoError(w, http.StatusServiceUnavailable, "The demo could not initialize. Try again.")
			return
		}
		writeCookie(w, r, id)
	}
	run, limited := m.lookup(id)
	switch {
	case limited:
		w.Header().Set("Retry-After", "10")
		demoError(w, http.StatusTooManyRequests, "Too many demo requests. Try again in a few seconds.")
	case run == nil:
		demoJSON(w, struct {
			Active bool `json:"active"`
		}{})
	default:
		m.writeStatus(w, id, run)
	}
}

func (m *demoManager) writeStatus(w http.ResponseWriter, id string, run *demoRun) {
	run.mu.Lock()
	snapshot := run.fleet.coordinator.Snapshot()
	failed := run.failed(snapshot, m.limits.stageTimeout)
	run.mu.Unlock()
	if failed {
		m.retire(id, run)
		demoError(w, http.StatusGone, "This demo stopped before finishing. Start a new demo to try again.")
		return
	}
	m.mu.Lock()
	expires := run.expires
	m.mu.Unlock()
	demoJSON(w, demoSnapshot{
		Status: snapshot, Active: true, ExpectedAgents: len(fleetIDs), ExpectedPilots: 1,
		ExpiresAt: expires, SecondsLeft: max(0, int((time.Until(expires)+time.Second-1)/time.Second)),
	})
}

func (d *demoRun) failed(snapshot ferry.Status, timeout time.Duration) bool {
	if d.closed || d.fleet.ctx.Err() != nil || !d.fleet.coordinator.OriginAvailable(d.fleet.ctx) {
		return true
	}
	if time.Since(d.phaseSince) < timeout {
		return false
	}
	if snapshot.Phase == "pilot" {
		return !snapshot.Promotion.Allowed
	}
	staged := 0
	for _, node := range snapshot.Nodes {
		if node.State == "staged" && node.Online {
			staged++
		}
	}
	return staged != len(fleetIDs)
}

func (m *demoManager) promote(w http.ResponseWriter, r *http.Request) {
	id := cookieID(r)
	run, limited := m.lookup(id)
	if limited {
		w.Header().Set("Retry-After", "10")
		demoError(w, http.StatusTooManyRequests, "Too many demo requests. Try again in a few seconds.")
		return
	}
	if run == nil {
		demoError(w, http.StatusGone, "Start a demo before promoting its release.")
		return
	}
	run.mu.Lock()
	before := run.fleet.coordinator.Snapshot()
	if run.failed(before, m.limits.stageTimeout) {
		run.mu.Unlock()
		m.retire(id, run)
		demoError(w, http.StatusGone, "This demo stopped before finishing. Start a new demo to try again.")
		return
	}
	defer run.mu.Unlock()
	// Only the known promotion route receives this visitor fleet's internal credential.
	req, _ := http.NewRequestWithContext(r.Context(), http.MethodPost, "/api/promote", nil)
	req.Header.Set("Authorization", "Bearer "+run.fleet.admin)
	run.fleet.handler.ServeHTTP(w, req)
	if before.Phase == "pilot" && run.fleet.coordinator.Snapshot().Phase == "all" {
		run.phaseSince = time.Now()
	}
}

func (m *demoManager) end(w http.ResponseWriter, r *http.Request) {
	id := cookieID(r)
	m.mu.Lock()
	pending := m.launches[id]
	m.mu.Unlock()
	if pending != nil {
		select {
		case <-r.Context().Done():
			return
		case <-pending:
		}
	}
	m.retire(id, nil)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusNoContent)
}

func (m *demoManager) retire(id string, expected *demoRun) {
	m.mu.Lock()
	run := m.sessions[id]
	if run != nil && (expected == nil || run == expected) {
		delete(m.sessions, id)
	} else {
		run = nil
	}
	m.mu.Unlock()
	if run != nil {
		m.dispose(run)
	}
}

func (m *demoManager) dispose(run *demoRun) {
	run.mu.Lock()
	run.closed = true
	run.fleet.close()
	run.mu.Unlock()
	m.releaseSlot()
}

func (m *demoManager) sweep() {
	defer close(m.janitor)
	ticker := time.NewTicker(m.limits.sweep)
	defer ticker.Stop()
	for {
		select {
		case <-m.ctx.Done():
			return
		case now := <-ticker.C:
			m.mu.Lock()
			var expired []*demoRun
			for id, run := range m.sessions {
				if run.expired(now, m.limits.idle) || run.fleet.ctx.Err() != nil {
					delete(m.sessions, id)
					expired = append(expired, run)
				}
			}
			m.mu.Unlock()
			for _, run := range expired {
				m.dispose(run)
			}
		}
	}
}

func (m *demoManager) close() {
	m.mu.Lock()
	m.closed = true
	m.cancel()
	remaining := m.sessions
	m.sessions = nil
	m.mu.Unlock()
	<-m.janitor
	for _, run := range remaining {
		m.dispose(run)
	}
	m.runs.Wait()
}
