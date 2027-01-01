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
	integrity fileIntegrity
}

func (r *localRelease) chunkPath(index int) string {
	return filepath.Join(r.cache, strconv.Itoa(index))
}

type Agent struct {
	config     AgentConfig
	client     *http.Client
	peerClient *http.Client
	mu         sync.RWMutex
	current    *localRelease
	report     Report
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
	for ctx.Err() == nil {
		delay, err := a.cycle(ctx)
		if err != nil && ctx.Err() == nil {
			if a.report.State != "staged" {
				a.report.State = "retrying"
			}
			log.Printf("%s: %v", a.config.ID, err)
			delay = a.config.Poll
		}
		if delay > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(delay):
			}
		}
	}
}

func (a *Agent) cycle(ctx context.Context) (time.Duration, error) {
	active := a.current
	a.report.Ready = nil
	if active != nil {
		if a.report.State == "staged" && !active.integrity.matches(ctx, active.output, active.manifest) {
			a.report.State = "downloading"
		}
		for index, ready := range active.ready {
			if ready {
				a.report.Ready = append(a.report.Ready, index)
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
		return a.config.Poll, nil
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
		return a.config.Poll, nil
	}
	pending := make([]int, 0, a.config.Parallel)
	for index, ready := range active.ready {
		if !ready {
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
	err = a.download(ctx, active, pending, assignment.Peers)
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

	ticker := time.NewTicker(a.config.Poll)
	defer ticker.Stop()
	for {
		select {
		case err := <-result:
			return err
		case <-ctx.Done():
			return <-result
		case <-ticker.C:
			assignment, err := a.heartbeat(ctx)
			if err == nil && assignment.ReleaseID != releaseID {
				cancel()
				<-result
				return errAssignmentChanged
			}
		}
	}
}

func (a *Agent) heartbeat(ctx context.Context) (Assignment, error) {
	payload, err := json.Marshal(a.report)
	if err != nil {
		return Assignment{}, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", a.config.Coordinator+"/api/heartbeat", bytes.NewReader(payload))
	if err != nil {
		return Assignment{}, err
	}
	req.Header.Set("Authorization", "Bearer "+a.config.AgentToken)
	req.Header.Set("Content-Type", "application/json")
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
	return result, err
}

func (a *Agent) activate(ctx context.Context, manifest Manifest) error {
	if err := manifest.Validate(); err != nil {
		return err
	}
	cache := filepath.Join(a.config.DataDir, "cache", manifest.ID)
	staged := filepath.Join(a.config.DataDir, "staged", manifest.ID)
	for _, directory := range []string{cache, staged} {
		if err := os.MkdirAll(directory, 0o700); err != nil {
			return err
		}
	}
	release := &localRelease{
		manifest: manifest, cache: cache, output: filepath.Join(staged, manifest.Name),
		ready: make([]bool, len(manifest.Chunks)),
	}
	for index := range release.ready {
		data, err := readChunk(release, index)
		if err == nil {
			release.ready[index] = manifest.verifyChunk(index, data)
		}
	}
	a.mu.Lock()
	a.current = release
	a.mu.Unlock()
	a.report.ReleaseID, a.report.State = manifest.ID, "downloading"
	a.report.OriginBytes, a.report.PeerBytes, a.report.PeerFailures = 0, 0, 0
	if !slices.Contains(release.ready, false) && release.integrity.matches(ctx, release.output, manifest) {
		a.report.State = "staged"
	}
	return nil
}

type transferResult struct {
	index    int
	peer     bool
	failures int64
	err      error
}

func (a *Agent) download(ctx context.Context, release *localRelease, pending []int, peers []Peer) error {
	var completed []transferResult
	err := a.withHeartbeats(ctx, release.manifest.ID, func(ctx context.Context) error {
		results := make(chan transferResult, len(pending))
		for _, index := range pending {
			go func(index int) {
				results <- a.downloadChunk(ctx, release, index, peers)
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
		release.ready[result.index] = true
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

func (a *Agent) downloadChunk(ctx context.Context, release *localRelease, index int, peers []Peer) transferResult {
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
		data, result.err = a.fetch(ctx, a.client, a.config.Coordinator+"/api/origin"+suffix, release, index, true)
		if result.err != nil {
			return result
		}
	}
	result.err = writeAtomic(release.chunkPath(index), func(file *os.File) error {
		_, err := file.Write(data)
		return err
	})
	return result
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
	file, err := os.Open(release.chunkPath(index))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return io.ReadAll(io.LimitReader(file, release.manifest.chunkLength(index)+1))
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
				release.ready[index] = false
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
