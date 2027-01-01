package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"wavedepot/internal/ferry"
)

var fleetIDs = [...]string{"demo-pilot", "demo-stable-1", "demo-stable-2", "demo-stable-3", "demo-stable-4", "demo-stable-5"}

type fleet struct {
	ctx         context.Context
	cancel      context.CancelFunc
	root        string
	admin       string
	coordinator *ferry.Coordinator
	handler     http.Handler
	servers     []*http.Server
	workers     sync.WaitGroup
	requests    sync.RWMutex
}

func randomID() (string, error) {
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(secret[:]), nil
}

func startFleet(parent context.Context, base, source, admin string) (_ *fleet, err error) {
	root, err := os.MkdirTemp(base, "fleet-")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	f := &fleet{ctx: ctx, cancel: cancel, root: root, admin: admin}
	defer func() {
		if err != nil {
			f.close()
		}
	}()
	devices := make([]ferry.Device, 0, len(fleetIDs))
	for index, id := range fleetIDs {
		token, err := randomID()
		if err != nil {
			return nil, err
		}
		device := ferry.Device{ID: id, Site: "demo-east", Ring: "stable", Token: token}
		if index == 0 {
			device.Ring = "pilot"
		}
		if index >= 3 {
			device.Site = "demo-west"
		}
		devices = append(devices, device)
	}
	release := filepath.Join(root, "release")
	if _, err := ferry.Publish(source, release, ferry.DefaultChunkSize); err != nil {
		return nil, err
	}
	f.coordinator, err = ferry.NewCoordinator(release, devices, admin, 30*time.Second, ferry.SitePolicy{WaveSize: 1, OriginLimit: 1, SeedTimeout: 750 * time.Millisecond})
	if err != nil {
		return nil, err
	}
	f.handler = f.guard(f.coordinator.Handler())
	internal, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	f.serve(internal, f.handler)
	origin := "http://" + internal.Addr().String()
	for _, device := range devices {
		peer, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			return nil, err
		}
		agent, err := ferry.NewAgent(ferry.AgentConfig{
			ID: device.ID, Site: device.Site, Ring: device.Ring, Coordinator: origin, AgentToken: device.Token,
			DataDir: filepath.Join(root, device.ID), Port: peer.Addr().(*net.TCPAddr).Port,
			Parallel: 2, Poll: time.Second,
		})
		if err != nil {
			_ = peer.Close()
			return nil, err
		}
		f.serve(peer, f.guard(agent.Handler()))
		f.workers.Add(1)
		go func() {
			defer f.workers.Done()
			agent.Run(ctx)
		}()
	}
	return f, ctx.Err()
}

func (f *fleet) guard(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.RLock()
		defer f.requests.RUnlock()
		if f.ctx.Err() != nil {
			http.Error(w, "fleet stopped", http.StatusServiceUnavailable)
			return
		}
		handler.ServeHTTP(w, r)
	})
}

func (f *fleet) serve(listener net.Listener, handler http.Handler) {
	server := newHTTPServer(handler)
	f.servers = append(f.servers, server)
	f.workers.Add(1)
	go func() {
		defer f.workers.Done()
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("synthetic fleet listener failed: %v", err)
			f.cancel()
		}
	}()
}

func (f *fleet) close() {
	f.cancel()
	for _, server := range f.servers {
		_ = server.Close()
	}
	f.workers.Wait()
	// http.Server.Close stops the connections before all handlers have returned.
	f.requests.Lock()
	defer f.requests.Unlock()
	if err := os.RemoveAll(f.root); err != nil {
		log.Printf("could not clean up synthetic fleet files: %v", err)
	}
}
