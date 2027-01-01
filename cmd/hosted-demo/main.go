// Command hosted-demo runs synthetic WaveDepot fleets behind Render's HTTPS edge.
package main

import (
	"context"
	"errors"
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

	"wavedepot/internal/ferry"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	admin := ferry.ConfigEnv("ADMIN_TOKEN")
	if len(admin) < 32 {
		return fmt.Errorf("WAVEDEPOT_ADMIN_TOKEN must be a deployment-specific secret of at least 32 characters")
	}
	port := os.Getenv("PORT")
	if port == "" {
		port = "10000"
	}
	if n, err := strconv.Atoi(port); err != nil || n < 1 || n > 65535 {
		return fmt.Errorf("invalid PORT")
	}
	root, err := os.MkdirTemp("", "wavedepot-hosted-demo-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(root)
	source := filepath.Join(root, "synthetic-update.bin")
	payload := make([]byte, 8<<20)
	generator := randv2.New(randv2.NewPCG(27, 2026))
	for i := range payload {
		payload[i] = byte(generator.Uint32())
	}
	if err := os.WriteFile(source, payload, 0600); err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	operator, err := startFleet(ctx, root, source, admin)
	if err != nil {
		return err
	}
	defer operator.close()
	demos := newDemoManager(ctx, root, source, demoDefaults)
	defer demos.close()
	server := newHTTPServer(publicHandler(operator, demos))
	listener, err := net.Listen("tcp", net.JoinHostPort(ferry.ConfigEnv("BIND_HOST"), port))
	if err != nil {
		return err
	}
	go func() {
		select {
		case <-ctx.Done():
		case <-operator.ctx.Done():
		}
		_ = server.Close()
	}()
	log.Printf("WaveDepot hosted demo serving %s with up to %d visitor fleets", listener.Addr(), demoDefaults.maxFleets)
	err = server.Serve(listener)
	cancel()
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func publicHandler(operator *fleet, demos *demoManager) http.Handler {
	mux := http.NewServeMux()
	for _, route := range []string{
		"GET /{$}", "GET /index.html", "GET /style.css", "GET /dashboard.js",
		"GET /api/status", "POST /api/promote",
	} {
		mux.Handle(route, operator.handler)
	}
	demos.register(mux)
	mux.Handle("GET /healthz", operator.guard(operator.coordinator.HealthHandler(fleetIDs[:]...)))
	return mux
}

func newHTTPServer(handler http.Handler) *http.Server {
	return &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute,
	}
}
