// Command hosted-demo runs an isolated synthetic fleet behind Render's HTTPS edge.
// The LAN coordinator and peer endpoints listen only on loopback.
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log"
	randv2 "math/rand/v2"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"patchferry/internal/ferry"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	admin := os.Getenv("PATCHFERRY_ADMIN_TOKEN")
	if len(admin) < 32 {
		return fmt.Errorf("PATCHFERRY_ADMIN_TOKEN must be a deployment-specific secret of at least 32 characters")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "10000"
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("invalid PORT")
	}
	var token [32]byte
	if _, err := rand.Read(token[:]); err != nil {
		return err
	}
	agentToken := hex.EncodeToString(token[:])
	root, err := os.MkdirTemp("", "patchferry-hosted-demo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	// Deterministic, harmless synthetic data; not a real installer or customer artifact.
	payload := make([]byte, 8<<20)
	source := randv2.New(randv2.NewPCG(27, 2026))
	for i := range payload {
		payload[i] = byte(source.Uint32())
	}
	file := filepath.Join(root, "synthetic-update.bin")
	if err := os.WriteFile(file, payload, 0600); err != nil {
		return err
	}
	release := filepath.Join(root, "release")
	if _, err := ferry.Publish(file, release, ferry.DefaultChunkSize); err != nil {
		return err
	}
	coordinator, err := ferry.NewCoordinator(release, agentToken, admin, 30*time.Second)
	if err != nil {
		return err
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	handler := coordinator.Handler()
	listeners := []*http.Server{}
	defer func() {
		cancel()
		for _, s := range listeners {
			_ = s.Close()
		}
	}()
	start := func(l net.Listener, h http.Handler) {
		s := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute}
		listeners = append(listeners, s)
		go func() {
			if e := s.Serve(l); e != nil && e != http.ErrServerClosed {
				log.Printf("demo listener failed: %v", e)
				cancel()
			}
		}()
	}
	internal, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	start(internal, handler)
	origin := "http://" + internal.Addr().String()
	for i := 0; i < 6; i++ {
		ring, id := "stable", fmt.Sprintf("demo-stable-%d", i)
		if i == 0 {
			ring, id = "pilot", "demo-pilot"
		}
		peer, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return err
		}
		agent, err := ferry.NewAgent(ferry.AgentConfig{
			ID: id, Site: "hosted-demo", Ring: ring, Coordinator: origin, AgentToken: agentToken,
			DataDir: filepath.Join(root, id), Port: peer.Addr().(*net.TCPAddr).Port,
			Parallel: 4, Poll: time.Second,
		})
		if err != nil {
			_ = peer.Close()
			return err
		}
		start(peer, agent.Handler())
		go agent.Run(ctx)
	}
	// Render provides public TLS termination. Only dashboard assets and authenticated
	// operator APIs are routed here; enrollment, origin chunks, and peers stay private.
	public := http.NewServeMux()
	public.Handle("GET /{$}", handler)
	public.Handle("GET /index.html", handler)
	public.Handle("GET /style.css", handler)
	public.Handle("GET /dashboard.js", handler)
	public.Handle("GET /api/status", handler)
	public.Handle("POST /api/promote", handler)
	public.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = fmt.Fprintln(w, "ok")
	})
	external, err := net.Listen("tcp", ":"+port)
	if err != nil {
		return err
	}
	start(external, public)
	log.Printf("PatchFerry hosted synthetic demo serving %s (6 loopback agents)", external.Addr())
	<-ctx.Done()
	return nil
}
