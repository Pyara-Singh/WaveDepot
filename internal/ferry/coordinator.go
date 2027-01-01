package ferry

import (
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	maxReportJSON   = 256 << 10
	maxManifestJSON = 24 << 20
	maxPeers        = 16
	maxAgents       = 256
)

//go:embed web
var dashboard embed.FS

type Report struct {
	ID           string `json:"id"`
	Site         string `json:"site"`
	Ring         string `json:"ring"`
	Port         int    `json:"port"`
	WantPeers    bool   `json:"want_peers"`
	ReleaseID    string `json:"release_id"`
	Ready        []int  `json:"ready"`
	State        string `json:"state"`
	PeerBytes    int64  `json:"peer_bytes"`
	OriginBytes  int64  `json:"origin_bytes"`
	PeerFailures int64  `json:"peer_failures"`
}

type Peer struct {
	Address string `json:"address"`
	Ready   []int  `json:"ready"`
}

type Assignment struct {
	ReleaseID string    `json:"release_id"`
	Manifest  *Manifest `json:"manifest,omitempty"`
	Peers     []Peer    `json:"peers,omitempty"`
}

type NodeStatus struct {
	ID           string    `json:"id"`
	Site         string    `json:"site"`
	Ring         string    `json:"ring"`
	State        string    `json:"state"`
	Ready        int       `json:"ready"`
	LastSeen     time.Time `json:"last_seen"`
	Online       bool      `json:"online"`
	PeerBytes    int64     `json:"peer_bytes"`
	OriginBytes  int64     `json:"origin_bytes"`
	PeerFailures int64     `json:"peer_failures"`
}

type Status struct {
	Release        Manifest           `json:"release"`
	ChunkCount     int                `json:"chunk_count"`
	Phase          string             `json:"phase"`
	Promotion      PromotionReadiness `json:"promotion"`
	OriginBytes    int64              `json:"origin_bytes"`
	OriginRequests int64              `json:"origin_requests"`
	Nodes          []NodeStatus       `json:"nodes"`
	Sites          []SiteStatus       `json:"sites,omitempty"`
}

type PromotionReadiness struct {
	Allowed bool `json:"allowed"`
	Staged  int  `json:"staged"`
	Pilots  int  `json:"pilots"`
}

type session struct {
	report  Report
	address string
	seen    time.Time
	wave    int
}

type Coordinator struct {
	manifest       Manifest
	releaseDir     string
	agentToken     string
	adminToken     string
	peerTTL        time.Duration
	requiredPilots map[string]struct{}
	mu             sync.Mutex
	phase          string
	nodes          map[string]session
	originBytes    atomic.Int64
	originRequests atomic.Int64
	policy         SitePolicy
	sites          map[string]*siteRollout
}

func NewCoordinator(dir, agentToken, adminToken string, peerTTL time.Duration, requiredPilots ...string) (*Coordinator, error) {
	return NewCoordinatorWithSitePolicy(dir, agentToken, adminToken, peerTTL, SitePolicy{}, requiredPilots...)
}

func NewCoordinatorWithSitePolicy(dir, agentToken, adminToken string, peerTTL time.Duration, policy SitePolicy, requiredPilots ...string) (*Coordinator, error) {
	if agentToken == "" || adminToken == "" || agentToken == adminToken || peerTTL <= 0 {
		return nil, errors.New("distinct agent and admin tokens and a positive peer TTL are required")
	}
	if policy.WaveSize < 0 || policy.WaveSize > maxAgents || policy.OriginLimit < 0 || policy.OriginLimit > maxAgents {
		return nil, fmt.Errorf("site wave size and origin limit must be between 0 and %d", maxAgents)
	}
	pilots := make(map[string]struct{}, len(requiredPilots))
	for _, id := range requiredPilots {
		if !portableName.MatchString(id) {
			return nil, fmt.Errorf("invalid required pilot agent ID %q", id)
		}
		pilots[id] = struct{}{}
	}
	if len(pilots) > maxAgents {
		return nil, errors.New("required pilot agents exceed fleet capacity")
	}
	manifest, err := loadManifest(dir)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(filepath.Join(dir, "payload"))
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() != manifest.Size {
		return nil, errors.New("release payload size does not match the manifest")
	}
	phase := "pilot"
	saved, err := os.ReadFile(filepath.Join(dir, "phase"))
	switch {
	case err == nil && string(saved) == "all":
		phase = "all"
	case err == nil:
		return nil, errors.New("invalid persisted rollout phase")
	case !errors.Is(err, os.ErrNotExist):
		return nil, err
	}
	return &Coordinator{
		manifest: manifest, releaseDir: dir, agentToken: agentToken, adminToken: adminToken,
		peerTTL: peerTTL, requiredPilots: pilots, phase: phase, nodes: make(map[string]session),
		policy: policy, sites: make(map[string]*siteRollout),
	}, nil
}

func (c *Coordinator) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/heartbeat", auth(c.agentToken, c.heartbeat))
	mux.HandleFunc("GET /api/origin/{release}/{index}", auth(c.agentToken, c.origin))
	mux.HandleFunc("GET /api/status", auth(c.adminToken, c.status))
	mux.HandleFunc("POST /api/promote", auth(c.adminToken, c.promote))
	mux.HandleFunc("GET /healthz", c.HealthHandler())
	files, _ := fs.Sub(dashboard, "web")
	mux.Handle("GET /", http.FileServerFS(files))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Content-Security-Policy", "default-src 'self'; base-uri 'none'; frame-ancestors 'none'")
		w.Header().Set("Cache-Control", "no-store")
		mux.ServeHTTP(w, r)
	})
}

// HealthHandler checks the origin and, when specified, the fleet this instance manages.
func (c *Coordinator) HealthHandler(expectedAgents ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		if !c.originReady() || !c.fleetReady(expectedAgents) {
			http.Error(w, "not ready", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "ok\n")
	}
}

func (c *Coordinator) originReady() bool {
	path := filepath.Join(c.releaseDir, "payload")
	info, err := os.Stat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() != c.manifest.Size {
		return false
	}
	file, err := os.Open(path)
	if err != nil {
		return false
	}
	defer file.Close()
	var sample [1]byte
	_, err = file.ReadAt(sample[:], c.manifest.Size-1)
	return err == nil
}

func (c *Coordinator) fleetReady(expected []string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := time.Now()
	for _, id := range expected {
		node, exists := c.nodes[id]
		if !exists || now.Sub(node.seen) > c.peerTTL || node.report.State == "retrying" {
			return false
		}
		if c.eligible(node) {
			if node.report.ReleaseID != c.manifest.ID || node.report.State == "waiting" {
				return false
			}
		}
	}
	return true
}

func auth(token string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		actual, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || subtle.ConstantTimeCompare([]byte(token), []byte(actual)) != 1 {
			http.Error(w, "valid bearer token required", http.StatusUnauthorized)
			return
		}
		next(w, r)
	}
}

func (c *Coordinator) heartbeat(w http.ResponseWriter, r *http.Request) {
	var report Report
	if err := decodeJSON(r.Body, &report, maxReportJSON); err != nil || !c.validReport(report) {
		http.Error(w, "invalid agent report", http.StatusBadRequest)
		return
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		http.Error(w, "agent address unavailable", http.StatusBadRequest)
		return
	}
	ip, err := netip.ParseAddr(host)
	if err != nil {
		http.Error(w, "agent address unavailable", http.StatusBadRequest)
		return
	}
	now := time.Now()
	c.mu.Lock()
	previous, exists := c.nodes[report.ID]
	if exists && c.policy.enabled() && (previous.report.Site != report.Site || previous.report.Ring != report.Ring) {
		c.mu.Unlock()
		http.Error(w, "agent site and ring must stay fixed for this release", http.StatusConflict)
		return
	}
	if !exists && len(c.nodes) == maxAgents {
		for id, node := range c.nodes {
			if now.Sub(node.seen) > c.peerTTL {
				delete(c.nodes, id)
				c.pruneSite(node.report.Site)
			}
		}
		if len(c.nodes) == maxAgents {
			c.mu.Unlock()
			http.Error(w, "fleet is full", http.StatusServiceUnavailable)
			return
		}
	}
	c.nodes[report.ID] = session{
		report: report, address: net.JoinHostPort(ip.Unmap().String(), strconv.Itoa(report.Port)), seen: now,
		wave: previous.wave,
	}
	if c.policy.enabled() {
		if c.sites[report.Site] == nil {
			c.sites[report.Site] = &siteRollout{}
		}
		c.advanceSite(report.Site, now)
	}
	assignment := Assignment{}
	if c.eligible(c.nodes[report.ID]) {
		assignment.ReleaseID = c.manifest.ID
		if report.ReleaseID != c.manifest.ID {
			assignment.Manifest = &c.manifest
		}
		if report.WantPeers {
			assignment.Peers = c.peersFor(report, now)
		}
	}
	c.mu.Unlock()
	writeJSON(w, assignment)
}

func (c *Coordinator) validReport(report Report) bool {
	if !portableName.MatchString(report.ID) || !portableName.MatchString(report.Site) ||
		(report.Ring != "pilot" && report.Ring != "stable") || report.Port < 1 || report.Port > 65535 ||
		(report.ReleaseID != "" && !validDigest(report.ReleaseID)) || len(report.Ready) > MaxChunks ||
		report.PeerBytes < 0 || report.OriginBytes < 0 || report.PeerFailures < 0 {
		return false
	}
	switch report.State {
	case "waiting", "downloading", "staged", "retrying":
	default:
		return false
	}
	last := -1
	for _, index := range report.Ready {
		if index <= last || index >= MaxChunks || (report.ReleaseID == c.manifest.ID && index >= len(c.manifest.Chunks)) {
			return false
		}
		last = index
	}
	return true
}

func (c *Coordinator) eligible(node session) bool {
	return node.report.Ring == "pilot" || (c.phase == "all" &&
		(c.policy.WaveSize == 0 || node.wave != 0 || c.staged(node)))
}

func (c *Coordinator) peersFor(report Report, now time.Time) []Peer {
	candidates := make([]session, 0, len(c.nodes))
	for id, node := range c.nodes {
		if id != report.ID && node.report.Site == report.Site && node.report.ReleaseID == c.manifest.ID &&
			len(node.report.Ready) > 0 && c.eligible(node) && now.Sub(node.seen) <= c.peerTTL {
			candidates = append(candidates, node)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if len(a.report.Ready) == len(b.report.Ready) {
			return a.report.ID < b.report.ID
		}
		return len(a.report.Ready) > len(b.report.Ready)
	})
	count := min(len(candidates), maxPeers)
	peers := make([]Peer, 0, count)
	for _, node := range candidates[:count] {
		peers = append(peers, Peer{Address: node.address, Ready: node.report.Ready})
	}
	return peers
}

func (c *Coordinator) origin(w http.ResponseWriter, r *http.Request) {
	index, err := strconv.Atoi(r.PathValue("index"))
	if err != nil || index < 0 || index >= len(c.manifest.Chunks) || r.PathValue("release") != c.manifest.ID {
		http.NotFound(w, r)
		return
	}
	c.mu.Lock()
	agentID := r.Header.Get(originAgentHeader)
	if agentID == "" {
		agentID = r.Header.Get(legacyOriginAgentHeader)
	}
	node, registered := c.nodes[agentID]
	allowed := registered && c.eligible(node) && time.Since(node.seen) <= c.peerTTL
	site := c.sites[node.report.Site]
	limited := false
	if allowed && site != nil && r.Method == http.MethodGet {
		limited = c.policy.OriginLimit > 0 && site.inFlight >= c.policy.OriginLimit
		if limited {
			site.throttled++
		} else {
			site.inFlight++
			site.peak = max(site.peak, site.inFlight)
		}
	}
	c.mu.Unlock()
	if !allowed {
		http.Error(w, "agent is outside the current rollout", http.StatusForbidden)
		return
	}
	if limited {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "site origin download limit reached", http.StatusTooManyRequests)
		return
	}
	var written int64
	if site != nil && r.Method == http.MethodGet {
		defer func() {
			c.mu.Lock()
			site.inFlight--
			site.bytes += written
			c.pruneSite(node.report.Site)
			c.mu.Unlock()
		}()
	}
	file, err := os.Open(filepath.Join(c.releaseDir, "payload"))
	if err != nil {
		http.Error(w, "origin payload unavailable", http.StatusServiceUnavailable)
		return
	}
	defer file.Close()
	length := c.manifest.chunkLength(index)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	if r.Method == http.MethodHead {
		return
	}
	c.originRequests.Add(1)
	written, _ = io.Copy(w, io.NewSectionReader(file, int64(index)*int64(c.manifest.ChunkSize), length))
	c.originBytes.Add(written)
}

func (c *Coordinator) promote(w http.ResponseWriter, _ *http.Request) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.phase == "pilot" {
		readiness := c.promotionReadiness(time.Now())
		if !readiness.Allowed {
			if readiness.Pilots == 0 {
				http.Error(w, "At least one pilot agent must check in and stage the update.", http.StatusConflict)
			} else {
				http.Error(w, fmt.Sprintf("Wait for all pilot agents to be online and staged (%d of %d ready).", readiness.Staged, readiness.Pilots), http.StatusConflict)
			}
			return
		}
		err := writeAtomic(filepath.Join(c.releaseDir, "phase"), func(file *os.File) error {
			_, err := io.WriteString(file, "all")
			return err
		})
		if err != nil {
			http.Error(w, "could not save rollout phase", http.StatusInternalServerError)
			return
		}
		c.phase = "all"
		now := time.Now()
		for name := range c.sites {
			c.advanceSite(name, now)
		}
	}
	writeJSON(w, map[string]string{"phase": c.phase})
}

// The caller holds c.mu so the status and the promotion decision use one fleet view.
func (c *Coordinator) promotionReadiness(now time.Time) PromotionReadiness {
	pilots := make(map[string]struct{}, len(c.requiredPilots))
	for id := range c.requiredPilots {
		pilots[id] = struct{}{}
	}
	for id, node := range c.nodes {
		if node.report.Ring == "pilot" {
			pilots[id] = struct{}{}
		}
	}
	readiness := PromotionReadiness{Pilots: len(pilots)}
	for id := range pilots {
		node := c.nodes[id]
		if node.report.Ring == "pilot" && node.report.State == "staged" &&
			node.report.ReleaseID == c.manifest.ID && now.Sub(node.seen) <= c.peerTTL {
			readiness.Staged++
		}
	}
	readiness.Allowed = c.phase == "pilot" && readiness.Pilots > 0 && readiness.Pilots == readiness.Staged
	return readiness
}

func (c *Coordinator) status(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, c.Snapshot())
}

// Snapshot returns the same fleet measurements as the authenticated status endpoint.
func (c *Coordinator) Snapshot() Status {
	now := time.Now()
	c.mu.Lock()
	release := c.manifest
	release.Chunks = nil
	result := Status{
		Release: release, Phase: c.phase, OriginBytes: c.originBytes.Load(), OriginRequests: c.originRequests.Load(),
		ChunkCount: len(c.manifest.Chunks), Promotion: c.promotionReadiness(now), Nodes: make([]NodeStatus, 0, len(c.nodes)),
	}
	result.Sites = c.siteStatuses(now)
	for _, node := range c.nodes {
		report := node.report
		status := NodeStatus{
			ID: report.ID, Site: report.Site, Ring: report.Ring, State: "waiting", LastSeen: node.seen,
			Online: now.Sub(node.seen) <= c.peerTTL,
		}
		if report.ReleaseID == c.manifest.ID && c.eligible(node) {
			status.Ready, status.State = len(report.Ready), report.State
			status.PeerBytes, status.OriginBytes, status.PeerFailures = report.PeerBytes, report.OriginBytes, report.PeerFailures
		}
		result.Nodes = append(result.Nodes, status)
	}
	c.mu.Unlock()
	sort.Slice(result.Nodes, func(i, j int) bool { return result.Nodes[i].ID < result.Nodes[j].ID })
	return result
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}
