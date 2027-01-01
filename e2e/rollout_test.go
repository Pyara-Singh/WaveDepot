package e2e

import (
	"bytes"
	"crypto/ed25519"
	cryptoRand "crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"wavedepot/internal/ferry"
)

const (
	adminToken = "local-e2e-admin"
	chunkSize  = 256 << 10
)

func testDevice(id, site, ring string) ferry.Device {
	return ferry.Device{ID: id, Site: site, Ring: ring, Token: "local-e2e-fixture-token-for-agent-" + id}
}

type logs struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

type process struct {
	cmd    *exec.Cmd
	done   chan struct{}
	output logs
}

func start(t *testing.T, exe, token string, args ...string) *process {
	t.Helper()
	cmd := exec.Command(exe, args...)
	cmd.Env = append(os.Environ(), "WAVEDEPOT_ADMIN_TOKEN="+adminToken, "WAVEDEPOT_AGENT_TOKEN="+token)
	proc := &process{cmd: cmd, done: make(chan struct{})}
	cmd.Stdout, cmd.Stderr = &proc.output, &proc.output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = cmd.Wait()
		close(proc.done)
	}()
	t.Cleanup(func() {
		proc.stop()
		if t.Failed() {
			t.Logf("%v\n%s", args, proc.output.String())
		}
	})
	return proc
}

func (p *process) stop() {
	_ = p.cmd.Process.Kill()
	<-p.done
}

func eventual(t *testing.T, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

type fleet struct {
	t          *testing.T
	exe        string
	release    string
	enrollment string
	server     *process
	address    string
	client     *http.Client
}

func (f *fleet) serve(tlsFiles ...string) {
	f.t.Helper()
	args := []string{"serve", "-release", f.release, "-enrollment", f.enrollment, "-listen", "127.0.0.1:0", "-peer-ttl", "10s"}
	scheme := "http://"
	if len(tlsFiles) == 2 {
		args = append(args, "-tls-cert", tlsFiles[0], "-tls-key", tlsFiles[1])
		scheme = "https://"
	}
	f.server = start(f.t, f.exe, "", args...)
	eventual(f.t, "coordinator listener", func() bool {
		_, address, found := strings.Cut(f.server.output.String(), "Listening on ")
		if found {
			f.address = scheme + strings.Fields(address)[0]
		}
		return found
	})
}

func (f *fleet) launch(id, site, ring, path string, originOnly bool, extra ...string) *process {
	f.t.Helper()
	args := []string{
		"agent", "-coordinator", f.address, "-id", id, "-site", site,
		"-ring", ring, "-data", path, "-poll", "100ms", "-parallel", "1",
	}
	if originOnly {
		args = append(args, "-origin-only")
	}
	return start(f.t, f.exe, testDevice(id, site, ring).Token, append(args, extra...)...)
}

func (f *fleet) request(method, endpoint, token string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequest(method, f.address+endpoint, body)
	if err != nil {
		return nil, err
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	return f.client.Do(request)
}

func (f *fleet) check(method, endpoint, token string, body io.Reader, want int) []byte {
	f.t.Helper()
	response, err := f.request(method, endpoint, token, body)
	if err != nil {
		f.t.Fatal(err)
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	if err != nil || response.StatusCode != want {
		f.t.Fatalf("%s %s got %s, %v, %s", method, endpoint, response.Status, err, data)
	}
	return data
}

func (f *fleet) status() ferry.Status {
	f.t.Helper()
	var status ferry.Status
	data := f.check("GET", "/api/status", adminToken, nil, http.StatusOK)
	if err := json.Unmarshal(data, &status); err != nil {
		f.t.Fatal(err)
	}
	return status
}

func (f *fleet) wait(id, state string) ferry.NodeStatus {
	f.t.Helper()
	var match ferry.NodeStatus
	eventual(f.t, id+" "+state, func() bool {
		for _, node := range f.status().Nodes {
			if node.ID == id && node.State == state && node.Online {
				match = node
				return true
			}
		}
		return false
	})
	return match
}

func (f *fleet) promote() {
	f.t.Helper()
	cmd := exec.Command(f.exe, "promote", "-coordinator", f.address)
	cmd.Env = append(os.Environ(), "WAVEDEPOT_ADMIN_TOKEN="+adminToken)
	if output, err := cmd.CombinedOutput(); err != nil {
		f.t.Fatalf("promote: %v\n%s", err, output)
	}
}

func makeFleet(t *testing.T, exe, root string, artifact []byte, devices ...ferry.Device) (*fleet, ferry.Manifest) {
	t.Helper()
	source := filepath.Join(root, "update.bin")
	if err := os.WriteFile(source, artifact, 0o600); err != nil {
		t.Fatal(err)
	}
	releaseDir := filepath.Join(root, "release")
	cmd := exec.Command(exe, "publish", "-file", source, "-release", releaseDir, "-chunk-size", strconv.Itoa(chunkSize))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("publish: %v\n%s", err, output)
	}
	data, err := os.ReadFile(filepath.Join(releaseDir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var manifest ferry.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	enrollment := filepath.Join(root, "fleet.enrollment.json")
	encoded, err := json.Marshal(devices)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(enrollment, encoded, 0o600); err != nil {
		t.Fatal(err)
	}
	f := &fleet{t: t, exe: exe, release: releaseDir, enrollment: enrollment, client: &http.Client{Timeout: 2 * time.Second}}
	f.serve()
	return f, manifest
}

func checkArtifact(t *testing.T, agentDir string, manifest ferry.Manifest, original []byte) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(agentDir, "staged", manifest.ID, manifest.Name))
	if err != nil || !bytes.Equal(data, original) {
		t.Fatalf("staged output at %s differs from published artifact: %v", agentDir, err)
	}
}

func buildCLI(t *testing.T) string {
	t.Helper()
	exe := filepath.Join(t.TempDir(), "wavedepot")
	if runtime.GOOS == "windows" {
		exe += ".exe"
	}
	if output, err := exec.Command("go", "build", "-o", exe, "../cmd/wavedepot").CombinedOutput(); err != nil {
		t.Fatalf("build CLI: %v\n%s", err, output)
	}
	return exe
}

func TestCLIEndToEnd(t *testing.T) {
	exe := buildCLI(t)
	artifact := make([]byte, 12<<20+123)
	_, _ = rand.New(rand.NewSource(19)).Read(artifact)
	agents := 5
	if raw := os.Getenv("WAVEDEPOT_BENCH_AGENTS"); raw != "" {
		count, err := strconv.Atoi(raw)
		if err != nil || count < 2 || count > 100 {
			t.Fatal("WAVEDEPOT_BENCH_AGENTS must be between 2 and 100")
		}
		agents = count
	}
	originOnly := benchmark(t, exe, artifact, agents, true)
	peerAssisted := benchmark(t, exe, artifact, agents, false)
	t.Logf("Same %d-byte artifact, %d agents: origin-only=%d origin bytes (%s), peer-assisted=%d origin bytes (%s)",
		len(artifact), agents, originOnly.bytes, originOnly.elapsed.Round(time.Millisecond), peerAssisted.bytes, peerAssisted.elapsed.Round(time.Millisecond))
	if originOnly.bytes != int64(len(artifact)*agents) || peerAssisted.bytes != int64(len(artifact)) {
		t.Fatal("origin totals disagree with expected fleet-size-vs-one origin copies")
	}
	t.Run("fault-recovery", func(t *testing.T) {
		testFaults(t, exe, artifact[:chunkSize*3+123])
	})
	t.Run("tls-coordinator", func(t *testing.T) {
		testTLS(t, exe, artifact[:chunkSize+1])
	})
}

type trial struct {
	bytes   int64
	elapsed time.Duration
}

func benchmark(t *testing.T, exe string, artifact []byte, agents int, originOnly bool) trial {
	var result trial
	name := "peer-assisted"
	if originOnly {
		name = "origin-only"
	}
	t.Run(name, func(t *testing.T) {
		root := t.TempDir()
		pilot := testDevice("pilot", "lab", "pilot")
		devices := []ferry.Device{pilot}
		for i := 1; i < agents; i++ {
			devices = append(devices, testDevice(fmt.Sprintf("lab-%d", i), "lab", "stable"))
		}
		f, manifest := makeFleet(t, exe, root, artifact, devices...)
		if data := f.check("GET", "/", "", nil, http.StatusOK); !bytes.Contains(data, []byte("Rollout console")) {
			t.Fatal("embedded dashboard did not load")
		}
		f.check("GET", "/dashboard.js", "", nil, http.StatusOK)
		f.check("GET", "/api/status", pilot.Token, nil, http.StatusUnauthorized)
		f.check("POST", "/api/promote", pilot.Token, nil, http.StatusUnauthorized)
		for i := 1; i < agents; i++ {
			id := fmt.Sprintf("lab-%d", i)
			f.launch(id, "lab", "stable", filepath.Join(root, id), originOnly)
		}
		f.wait(fmt.Sprintf("lab-%d", agents-1), "waiting")
		if status := f.status(); status.OriginBytes != 0 || status.Phase != "pilot" {
			t.Fatalf("stable agents received bytes before promotion: %+v", status)
		}
		f.check("POST", "/api/promote", adminToken, nil, http.StatusConflict)
		started := time.Now()
		f.launch("pilot", "lab", "pilot", filepath.Join(root, "pilot"), originOnly)
		f.wait("pilot", "staged")
		f.promote()
		var staged ferry.Status
		eventual(t, "the whole fleet to stage the update", func() bool {
			staged = f.status()
			if len(staged.Nodes) != agents {
				return false
			}
			for _, node := range staged.Nodes {
				if node.State != "staged" {
					return false
				}
			}
			return true
		})
		result = trial{bytes: staged.OriginBytes, elapsed: time.Since(started)}
		for _, node := range staged.Nodes {
			checkArtifact(t, filepath.Join(root, node.ID), manifest, artifact)
			if !originOnly && node.Ring == "stable" && node.PeerBytes != manifest.Size {
				t.Fatalf("%s did not get its full update from peers: %+v", node.ID, node)
			}
		}
	})
	return result
}

func testTLS(t *testing.T, exe string, artifact []byte) {
	root := t.TempDir()
	f, manifest := makeFleet(t, exe, root, artifact, testDevice("tls-agent", "tls-site", "pilot"))
	f.server.stop()

	public, private, err := ed25519.GenerateKey(cryptoRand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "WaveDepot test CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true,
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	certDER, err := x509.CreateCertificate(cryptoRand.Reader, template, template, public, private)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatal(err)
	}
	cert, key := filepath.Join(root, "cert.pem"), filepath.Join(root, "key.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	if err := os.WriteFile(cert, certPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(key, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	f.serve(cert, key)
	if response, err := f.request("GET", "/api/status", adminToken, nil); err == nil {
		response.Body.Close()
		t.Fatal("an untrusted certificate was accepted")
	}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM(certPEM)
	f.client.Transport = &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}}
	path := filepath.Join(root, "tls-agent")
	f.launch("tls-agent", "tls-site", "pilot", path, false, "-trusted-ca", cert)
	f.wait("tls-agent", "staged")
	checkArtifact(t, path, manifest, artifact)
}

func testFaults(t *testing.T, exe string, artifact []byte) {
	root := t.TempDir()
	f, manifest := makeFleet(t, exe, root, artifact,
		testDevice("seed", "lab", "pilot"), testDevice("corruption-check", "lab", "stable"),
		testDevice("different-site", "other-site", "stable"), testDevice("drop", "drop-site", "stable"),
		testDevice("failover", "drop-site", "stable"), testDevice("stall", "resume-site", "stable"),
		testDevice("resume", "resume-site", "stable"))
	seedPath := filepath.Join(root, "seed")
	seed := f.launch("seed", "lab", "pilot", seedPath, false)
	f.wait("seed", "staged")
	cache := filepath.Join(seedPath, "cache", "sha256", manifest.Chunks[0])
	if err := os.WriteFile(cache, make([]byte, chunkSize), 0o600); err != nil {
		t.Fatal(err)
	}
	f.promote()
	f.launch("corruption-check", "lab", "stable", filepath.Join(root, "corruption"), false)
	node := f.wait("corruption-check", "staged")
	checkArtifact(t, filepath.Join(root, "corruption"), manifest, artifact)
	if node.PeerFailures == 0 || node.OriginBytes != chunkSize || node.PeerBytes != manifest.Size-chunkSize {
		t.Fatalf("corrupt peer chunk was not replaced by origin: %+v", node)
	}
	f.launch("different-site", "other-site", "stable", filepath.Join(root, "other"), false)
	node = f.wait("different-site", "staged")
	if node.PeerBytes != 0 || node.OriginBytes != manifest.Size {
		t.Fatalf("different sites exchanged chunks: %+v", node)
	}
	t.Run("dropped-peer-connection", func(t *testing.T) {
		fleet := *f
		fleet.t = t
		path := filepath.Join(root, "failover")
		trigger := faultyPeer(t, &fleet, manifest, artifact, "drop", "drop-site")
		fleet.launch("failover", "drop-site", "stable", path, false)
		trigger.drop(t)
		node := fleet.wait("failover", "staged")
		checkArtifact(t, path, manifest, artifact)
		if node.PeerFailures == 0 || node.PeerBytes != chunkSize || node.OriginBytes != manifest.Size-chunkSize {
			t.Fatalf("transfer did not switch from its disconnected peer to origin: %+v", node)
		}
	})
	t.Run("interrupted-agent-resume", func(t *testing.T) {
		fleet := *f
		fleet.t = t
		path := filepath.Join(root, "resume")
		trigger := faultyPeer(t, &fleet, manifest, artifact, "stall", "resume-site")
		node := fleet.launch("resume", "resume-site", "stable", path, false)
		trigger.wait(t)
		node.stop()
		trigger.server.Close()
		fleet.launch("resume", "resume-site", "stable", path, false)
		resumed := fleet.wait("resume", "staged")
		checkArtifact(t, path, manifest, artifact)
		if resumed.OriginBytes != manifest.Size-chunkSize || resumed.PeerBytes != 0 {
			t.Fatalf("verified chunk was not reused on restart: %+v", resumed)
		}
	})
	seed.stop()
	f.server.stop()
	f.serve()
	if status := f.status(); status.Phase != "all" {
		t.Fatalf("promotion was lost on restart: %+v", status)
	}
}

type stalledPeer struct {
	server *httptest.Server
	flight chan struct{}
}

func (p stalledPeer) wait(t *testing.T) {
	t.Helper()
	select {
	case <-p.flight:
	case <-time.After(15 * time.Second):
		t.Fatal("a peer did not start sending its second chunk")
	}
}

func (p stalledPeer) drop(t *testing.T) {
	t.Helper()
	p.wait(t)
	p.server.CloseClientConnections()
	p.server.Close()
}

func faultyPeer(t *testing.T, f *fleet, manifest ferry.Manifest, data []byte, id, site string) stalledPeer {
	t.Helper()
	flight := make(chan struct{})
	var once sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("GET /chunks/{release}/{index}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("release") != manifest.ID {
			http.NotFound(w, r)
			return
		}
		switch r.PathValue("index") {
		case "0":
			_, _ = w.Write(data[:chunkSize])
		case "1":
			w.Header().Set("Content-Length", strconv.Itoa(chunkSize))
			_, _ = w.Write(data[chunkSize : chunkSize+4096])
			w.(http.Flusher).Flush()
			once.Do(func() { close(flight) })
			<-r.Context().Done()
		default:
			http.NotFound(w, r)
		}
	})
	server := httptest.NewServer(mux)
	t.Cleanup(func() {
		server.CloseClientConnections()
		server.Close()
	})
	port := server.Listener.Addr().(*net.TCPAddr).Port
	report := ferry.Report{
		ID: id, Site: site, Ring: "stable", Port: port, ReleaseID: manifest.ID, Ready: []int{0, 1},
		State: "downloading",
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	f.check("POST", "/api/heartbeat", testDevice(id, site, "stable").Token, bytes.NewReader(encoded), http.StatusOK)
	return stalledPeer{server: server, flight: flight}
}
