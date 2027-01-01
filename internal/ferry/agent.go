package ferry

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type AgentConfig struct {
	ID          string
	Site        string
	Ring        string
	Coordinator string
	AgentToken  string
	DataDir     string
	Port        int
	Parallel    int
	Poll        time.Duration
	OriginOnly  bool
	Client      *http.Client
}

type localRelease struct {
	manifest  Manifest
	cache     string
	output    string
	ready     []bool
	positions map[string][]int
	cached    []bool
	integrity fileIntegrity
}

func (r *localRelease) chunkPath(index int) string {
	return filepath.Join(r.cache, r.manifest.Chunks[index])
}

type Agent struct {
	config     AgentConfig
	client     *http.Client
	peerClient *http.Client
	mu         sync.RWMutex
	current    *localRelease
	report     Report
	pollHint   time.Duration
	scheduling bool
}

var errAssignmentChanged = errors.New("rollout assignment changed")
var errSiteOriginBusy = errors.New("site origin download limit reached")

func NewAgent(config AgentConfig) (*Agent, error) {
	if !portableName.MatchString(config.ID) || !portableName.MatchString(config.Site) ||
		(config.Ring != "stable" && config.Ring != "pilot") || config.AgentToken == "" ||
		config.DataDir == "" || config.Port < 1 || config.Port > 65535 ||
		config.Parallel < 1 || config.Parallel > 32 || config.Poll <= 0 {
		return nil, errors.New("invalid agent configuration")
	}
	endpoint, err := CoordinatorURL(config.Coordinator)
	if err != nil {
		return nil, err
	}
	config.Coordinator = endpoint
	controlClient := &http.Client{Timeout: 15 * time.Second}
	if config.Client != nil {
		copy := *config.Client
		controlClient = &copy
	}
	noRedirect := func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	controlClient.CheckRedirect = noRedirect
	peerTransport := http.DefaultTransport.(*http.Transport).Clone()
	peerTransport.Proxy = nil
	return &Agent{
		config: config, client: controlClient,
		peerClient: &http.Client{Timeout: 2 * time.Second, CheckRedirect: noRedirect, Transport: peerTransport},
		report: Report{
			ID: config.ID, Site: config.Site, Ring: config.Ring, Port: config.Port,
			WantPeers: !config.OriginOnly, State: "waiting",
		},
	}, nil
}

func CoordinatorURL(raw string) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Hostname() == "" || (parsed.Scheme != "http" && parsed.Scheme != "https") ||
		parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "/" && parsed.Path != "") {
		return "", errors.New("expected an HTTP(S) coordinator origin without credentials or a path")
	}
	ip, _ := netip.ParseAddr(parsed.Hostname())
	if parsed.Scheme == "http" && parsed.Hostname() != "localhost" && !ip.IsLoopback() {
		return "", errors.New("non-loopback coordinators require HTTPS")
	}
	return strings.TrimSuffix(parsed.String(), "/"), nil
}

func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /chunks/{release}/{index}", a.serveChunk)
	return mux
}

func (a *Agent) serveChunk(w http.ResponseWriter, req *http.Request) {
	index, err := strconv.Atoi(req.PathValue("index"))
	a.mu.RLock()
	active := a.current
	if err != nil || active == nil || req.PathValue("release") != active.manifest.ID ||
		index < 0 || index >= len(active.ready) || !active.ready[index] {
		a.mu.RUnlock()
		http.NotFound(w, req)
		return
	}
	a.mu.RUnlock()

	file, err := os.Open(active.chunkPath(index))
	if err != nil {
		http.NotFound(w, req)
		return
	}
	defer file.Close()
	length := active.manifest.chunkLength(index)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
	_, _ = io.CopyN(w, file, length)
}

func (a *Agent) Run(ctx context.Context) {
	defer a.peerClient.CloseIdleConnections()
	for ctx.Err() == nil {
		delay, err := a.cycle(ctx)
		if err != nil && ctx.Err() == nil {
			if a.report.State != "staged" {
				a.report.State = "retrying"
			}
			log.Printf("%s: %v", a.config.ID, err)
			delay = a.pollInterval()
		}
		if delay > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(delay):
			}
		}
	}
}

func (a *Agent) pollInterval() time.Duration {
	if a.pollHint > 0 {
		return min(a.config.Poll, a.pollHint)
	}
	return a.config.Poll
}

func (a *Agent) cycle(ctx context.Context) (time.Duration, error) {
	active := a.current
	a.report.Ready = nil
	a.report.CacheBytes = 0
	if active != nil {
		if a.report.State == "staged" && !active.integrity.matches(ctx, active.output, active.manifest) {
			a.report.State = "downloading"
		}
		for index, ready := range active.ready {
			if ready {
				a.report.Ready = append(a.report.Ready, index)
				if active.cached[index] {
					a.report.CacheBytes += active.manifest.chunkLength(index)
				}
			}
		}
	}
	assignment, err := a.heartbeat(ctx)
	if err != nil {
		return 0, err
	}
	if assignment.ReleaseID == "" {
		a.mu.Lock()
		a.current = nil
		a.mu.Unlock()
		a.report.ReleaseID, a.report.State = "", "waiting"
		return a.pollInterval(), nil
	}
	if active == nil || active.manifest.ID != assignment.ReleaseID {
		if assignment.Manifest == nil || assignment.Manifest.ID != assignment.ReleaseID {
			return 0, errors.New("coordinator returned an incomplete assignment")
		}
		if err := a.activate(ctx, *assignment.Manifest); err != nil {
			return 0, err
		}
		// Announce recovered chunks and the assignment before downloading.
		return 0, nil
	}
	if a.report.State == "staged" {
		return a.pollInterval(), nil
	}
	parallel := a.config.Parallel
	slots := parallel
	if assignment.OriginSlots != nil {
		slots = min(parallel, max(0, *assignment.OriginSlots))
		if len(assignment.Peers) == 0 {
			parallel = max(1, slots)
		}
	}
	pending := make([]int, 0, parallel)
	for index, ready := range active.ready {
		if !ready && active.positions[active.manifest.Chunks[index]][0] == index {
			pending = append(pending, index)
			if len(pending) == cap(pending) {
				break
			}
		}
	}
	if len(pending) == 0 {
		err := a.withHeartbeats(ctx, active.manifest.ID, func(ctx context.Context) error {
			return a.stage(ctx, active)
		})
		if errors.Is(err, errAssignmentChanged) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		a.report.State = "staged"
		log.Printf("%s staged %s", a.config.ID, active.output)
		return 0, nil
	}
	a.report.State = "downloading"
	err = a.download(ctx, active, pending, assignment.Peers, slots)
	if errors.Is(err, errNoOriginSlot) {
		return min(a.pollInterval(), 100*time.Millisecond+rand.N(100*time.Millisecond)), nil
	}
	if errors.Is(err, errSiteOriginBusy) {
		err = a.withHeartbeats(ctx, active.manifest.ID, func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second + rand.N(250*time.Millisecond)):
				return nil
			}
		})
	}
	if errors.Is(err, errAssignmentChanged) {
		return 0, nil
	}
	return 0, err
}

func (a *Agent) withHeartbeats(ctx context.Context, releaseID string, work func(context.Context) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- work(ctx)
		cancel()
	}()

	ticker := time.NewTicker(a.pollInterval())
	defer ticker.Stop()
	for {
		select {
		case err := <-result:
			return err
		case <-ctx.Done():
			return <-result
		case <-ticker.C:
			assignment, err := a.heartbeat(ctx)
			ticker.Reset(a.pollInterval())
			if err == nil && assignment.ReleaseID != releaseID {
				cancel()
				<-result
				return errAssignmentChanged
			}
		}
	}
}

func (a *Agent) heartbeat(ctx context.Context) (Assignment, error) {
	report := a.report
	if !a.scheduling {
		report.CacheBytes = 0
	}
	payload, err := json.Marshal(report)
	if err != nil {
		return Assignment{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", a.config.Coordinator+"/api/heartbeat", bytes.NewReader(payload))
	if err != nil {
		return Assignment{}, err
	}
	req.Header.Set("Authorization", "Bearer "+a.config.AgentToken)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(schedulingHeader, "1")
	res, err := a.client.Do(req)
	if err != nil {
		return Assignment{}, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return Assignment{}, fmt.Errorf("heartbeat returned %s", res.Status)
	}
	var result Assignment
	err = decodeJSON(res.Body, &result, maxManifestJSON)
	if err == nil {
		a.scheduling = res.Header.Get(schedulingHeader) == "1"
		a.pollHint = time.Duration(result.PollMillis) * time.Millisecond
	}
	return result, err
}

func (a *Agent) activate(ctx context.Context, manifest Manifest) error {
	if err := manifest.Validate(); err != nil {
		return err
	}
	cache := filepath.Join(a.config.DataDir, "cache", "sha256")
	staged := filepath.Join(a.config.DataDir, "staged", manifest.ID)
	for _, directory := range []string{cache, staged} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return err
		}
	}
	release := &localRelease{
		manifest: manifest, cache: cache, output: filepath.Join(staged, manifest.Name),
		ready: make([]bool, len(manifest.Chunks)), cached: make([]bool, len(manifest.Chunks)),
		positions: make(map[string][]int, len(manifest.Chunks)),
	}
	for index, digest := range manifest.Chunks {
		release.positions[digest] = append(release.positions[digest], index)
	}
	// Scanning a large cache can outlast a heartbeat. Only publish the new
	// release to peer handlers after the scan and assignment check finish.
	var alreadyStaged bool
	err := a.withHeartbeats(ctx, manifest.ID, func(ctx context.Context) error {
		if err := a.recoverCache(ctx, release); err != nil {
			return err
		}
		alreadyStaged = !slices.Contains(release.ready, false) && release.integrity.matches(ctx, release.output, manifest)
		return ctx.Err()
	})
	if err != nil {
		return err
	}
	a.mu.Lock()
	a.current = release
	a.mu.Unlock()
	a.report.ReleaseID, a.report.State = manifest.ID, "downloading"
	a.report.OriginBytes, a.report.PeerBytes, a.report.PeerFailures = 0, 0, 0
	if alreadyStaged {
		a.report.State = "staged"
	}
	return nil
}

func (a *Agent) recoverCache(ctx context.Context, release *localRelease) error {
	m := release.manifest
	for digest, positions := range release.positions {
		if err := ctx.Err(); err != nil {
			return err
		}
		index := positions[0]
		data, err := readChunk(release, index)
		if err != nil || !m.verifyChunk(index, data) {
			// Import verified partial downloads from pre-deduplication agents.
			legacy := filepath.Join(a.config.DataDir, "cache", m.ID, strconv.Itoa(index))
			data, err = readBounded(legacy, m.chunkLength(index))
			if err != nil || !m.verifyChunk(index, data) {
				continue
			}
			if err := storeChunk(release, index, data); err != nil {
				return err
			}
		}
		release.mark(digest, true, -1)
	}
	return nil
}

// All occurrences use the same verified file. Only the fetched occurrence
// counts as network traffic, even when a manifest repeats the same digest.
func (r *localRelease) mark(digest string, ready bool, fetched int) {
	for _, index := range r.positions[digest] {
		r.ready[index] = ready
		r.cached[index] = ready && index != fetched
	}
}

type transferResult struct {
	index    int
	peer     bool
	failures int64
	err      error
}

var errNoOriginSlot = errors.New("waiting for a free origin slot")

func (a *Agent) download(ctx context.Context, release *localRelease, pending []int, peers []Peer, slots int) error {
	// Peer transfers retain full parallelism. Limit even the fallbacks from
	// slow or corrupt peers to the coordinator's most recent slot count.
	origin := make(chan struct{}, slots)
	var completed []transferResult
	err := a.withHeartbeats(ctx, release.manifest.ID, func(ctx context.Context) error {
		results := make(chan transferResult, len(pending))
		for _, index := range pending {
			go func(index int) {
				results <- a.downloadChunk(ctx, release, index, peers, origin)
			}(index)
		}
		completed = make([]transferResult, 0, len(pending))
		for range pending {
			completed = append(completed, <-results)
		}
		return nil
	})
	// Heartbeats use the previous batch's snapshot while the workers run.
	var failure error
	for _, result := range completed {
		a.report.PeerFailures += result.failures
		if result.err != nil {
			if failure == nil || !errors.Is(result.err, errSiteOriginBusy) {
				failure = result.err
			}
			continue
		}
		a.mu.Lock()
		release.mark(release.manifest.Chunks[result.index], true, result.index)
		a.mu.Unlock()
		if result.peer {
			a.report.PeerBytes += release.manifest.chunkLength(result.index)
		} else {
			a.report.OriginBytes += release.manifest.chunkLength(result.index)
		}
	}
	if err != nil {
		return err
	}
	return failure
}

func (a *Agent) downloadChunk(ctx context.Context, release *localRelease, index int, peers []Peer, origin chan struct{}) transferResult {
	result := transferResult{index: index}
	suffix := "/" + release.manifest.ID + "/" + strconv.Itoa(index)
	var data []byte
	peerContext, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	for offset := range peers {
		if peerContext.Err() != nil {
			break
		}
		peer := peers[(index+offset)%len(peers)]
		if _, found := slices.BinarySearch(peer.Ready, index); !found || a.config.OriginOnly {
			continue
		}
		if _, err := netip.ParseAddrPort(peer.Address); err != nil {
			continue
		}
		candidate, err := a.fetch(peerContext, a.peerClient, "http://"+peer.Address+"/chunks"+suffix, release, index, false)
		if err != nil {
			result.failures++
			continue
		}
		data, result.peer = candidate, true
		break
	}
	if !result.peer {
		if cap(origin) == 0 {
			result.err = errNoOriginSlot
			return result
		}
		select {
		case origin <- struct{}{}:
		case <-ctx.Done():
			result.err = ctx.Err()
			return result
		}
		data, result.err = a.fetch(ctx, a.client, a.config.Coordinator+"/api/origin"+suffix, release, index, true)
		<-origin
		if result.err != nil {
			return result
		}
	}
	result.err = storeChunk(release, index, data)
	return result
}

func storeChunk(release *localRelease, index int, data []byte) error {
	return writeAtomic(release.chunkPath(index), func(file *os.File) error {
		_, err := file.Write(data)
		return err
	})
}

func (a *Agent) fetch(ctx context.Context, client *http.Client, address string, release *localRelease, index int, origin bool) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", address, nil)
	if err != nil {
		return nil, err
	}
	if origin {
		req.Header.Set("Authorization", "Bearer "+a.config.AgentToken)
		req.Header.Set(originAgentHeader, a.config.ID)
		req.Header.Set(legacyOriginAgentHeader, a.config.ID)
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if origin && res.StatusCode == http.StatusTooManyRequests {
		return nil, errSiteOriginBusy
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("chunk %d returned %s", index, res.Status)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, release.manifest.chunkLength(index)+1))
	if err != nil {
		return nil, err
	}
	if !release.manifest.verifyChunk(index, data) {
		return nil, fmt.Errorf("chunk %d failed length or SHA-256 verification", index)
	}
	return data, nil
}

func readChunk(release *localRelease, index int) ([]byte, error) {
	return readBounded(release.chunkPath(index), release.manifest.chunkLength(index))
}

func readBounded(path string, length int64) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(io.LimitReader(file, length+1))
}

func (a *Agent) stage(ctx context.Context, release *localRelease) error {
	return writeAtomic(release.output, func(output *os.File) error {
		digest := sha256.New()
		writer := io.MultiWriter(output, digest)
		for index := range release.ready {
			if err := ctx.Err(); err != nil {
				return err
			}
			data, err := readChunk(release, index)
			if err != nil || !release.manifest.verifyChunk(index, data) {
				a.mu.Lock()
				release.mark(release.manifest.Chunks[index], false, -1)
				a.mu.Unlock()
				return fmt.Errorf("cached chunk %d failed verification; will download it again", index)
			}
			if _, err := writer.Write(data); err != nil {
				return err
			}
		}
		if hex.EncodeToString(digest.Sum(nil)) != release.manifest.SHA256 {
			return errors.New("assembled artifact failed SHA-256 verification")
		}
		return ctx.Err()
	})
}
