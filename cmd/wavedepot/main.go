package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"wavedepot/internal/ferry"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		log.Print(err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 0 || args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Println("WaveDepot commands: publish, serve, agent, status, promote")
		fmt.Println("Run wavedepot <command> -h for options.")
		return nil
	}
	switch args[0] {
	case "publish":
		return publish(args[1:])
	case "serve":
		return serve(ctx, args[1:])
	case "agent":
		return agent(ctx, args[1:])
	case "status", "promote":
		return admin(ctx, args[0], args[1:])
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func publish(args []string) error {
	flags := flag.NewFlagSet("publish", flag.ContinueOnError)
	file := flags.String("file", "", "update file to publish")
	release := flags.String("release", "", "new directory for the release snapshot")
	chunk := flags.Int("chunk-size", ferry.DefaultChunkSize, "chunk size in bytes")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *file == "" || *release == "" {
		return errors.New("-file and -release are required")
	}
	manifest, err := ferry.Publish(*file, *release, *chunk)
	if err != nil {
		return err
	}
	fmt.Printf("Published %s (%d bytes, %d chunks) as %s\n", manifest.Name, manifest.Size, len(manifest.Chunks), manifest.ID)
	return nil
}

func serve(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("serve", flag.ContinueOnError)
	release := flags.String("release", "", "published release directory")
	listen := flags.String("listen", "127.0.0.1:8080", "coordinator listen address")
	cert := flags.String("tls-cert", "", "coordinator TLS certificate (PEM)")
	key := flags.String("tls-key", "", "coordinator TLS private key (PEM)")
	peerTTL := flags.Duration("peer-ttl", 30*time.Second, "time before an agent is considered offline")
	seedTimeout := flags.Duration("seed-timeout", 750*time.Millisecond, "heartbeat timeout for a warming site seed on low-latency networks (0 uses peer TTL)")
	pilotAgents := flags.String("pilot-agents", "", "comma-separated pilot IDs required for promotion")
	enrollment := flags.String("enrollment", "", "JSON file of device IDs, sites, rings, and individual tokens")
	siteWaveSize := flags.Int("site-wave-size", 0, "agents per site wave after its seed stages; 0 disables waves")
	siteOriginLimit := flags.Int("site-origin-limit", 0, "simultaneous origin chunk downloads per site; 0 disables the cap")
	if err := parse(flags, args); err != nil {
		return err
	}
	if *release == "" {
		return errors.New("-release is required")
	}
	if *enrollment == "" {
		return errors.New("-enrollment is required")
	}
	if (*cert == "") != (*key == "") {
		return errors.New("-tls-cert and -tls-key must be supplied together")
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil {
		return err
	}
	ip, _ := netip.ParseAddr(host)
	if *cert == "" && !ip.IsLoopback() {
		return errors.New("the coordinator requires TLS when listening outside loopback")
	}
	var requiredPilots []string
	if *pilotAgents != "" {
		requiredPilots = strings.Split(*pilotAgents, ",")
		for index := range requiredPilots {
			requiredPilots[index] = strings.TrimSpace(requiredPilots[index])
		}
	}
	policy := ferry.SitePolicy{WaveSize: *siteWaveSize, OriginLimit: *siteOriginLimit, SeedTimeout: *seedTimeout}
	devices, err := ferry.LoadDevices(*enrollment)
	if err != nil {
		return err
	}
	coordinator, err := ferry.NewCoordinator(*release, devices, ferry.ConfigEnv("ADMIN_TOKEN"), *peerTTL, policy, requiredPilots...)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	return runHTTP(ctx, listener, coordinator.Handler(), *cert, *key)
}

func agent(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("agent", flag.ContinueOnError)
	config := ferry.AgentConfig{AgentToken: ferry.ConfigEnv("AGENT_TOKEN")}
	flags.StringVar(&config.ID, "id", "", "unique agent ID")
	flags.StringVar(&config.Site, "site", "local", "LAN group used for peer discovery")
	flags.StringVar(&config.Ring, "ring", "stable", "pilot or stable deployment ring")
	flags.StringVar(&config.Coordinator, "coordinator", "http://127.0.0.1:8080", "coordinator origin")
	flags.StringVar(&config.DataDir, "data", "", "agent storage directory")
	flags.IntVar(&config.Parallel, "parallel", 4, "number of simultaneous chunk downloads")
	flags.DurationVar(&config.Poll, "poll", time.Second, "heartbeat interval while idle or working on a release")
	flags.BoolVar(&config.OriginOnly, "origin-only", false, "download directly from the origin")
	listen := flags.String("listen", "127.0.0.1:0", "peer HTTP listen address")
	ca := flags.String("trusted-ca", "", "additional CA certificate for the coordinator (PEM)")
	if err := parse(flags, args); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	config.Port = listener.Addr().(*net.TCPAddr).Port
	config.Client, err = coordinatorClient(*ca)
	if err != nil {
		return err
	}
	node, err := ferry.NewAgent(config)
	if err != nil {
		return err
	}
	agentContext, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		node.Run(agentContext)
	}()
	err = runHTTP(agentContext, listener, node.Handler(), "", "")
	cancel()
	<-done
	return err
}

func admin(ctx context.Context, command string, args []string) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	address := flags.String("coordinator", "http://127.0.0.1:8080", "coordinator origin")
	ca := flags.String("trusted-ca", "", "additional CA certificate for the coordinator (PEM)")
	if err := parse(flags, args); err != nil {
		return err
	}
	token := ferry.ConfigEnv("ADMIN_TOKEN")
	if token == "" {
		return errors.New("WAVEDEPOT_ADMIN_TOKEN is required")
	}
	endpoint, err := ferry.CoordinatorURL(*address)
	if err != nil {
		return err
	}
	client, err := coordinatorClient(*ca)
	if err != nil {
		return err
	}
	method := http.MethodGet
	if command == "promote" {
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint+"/api/"+command, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		message, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("%s returned %s: %s", command, response.Status, message)
	}
	var result json.RawMessage
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return err
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}

func parse(flags *flag.FlagSet, args []string) error {
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	return nil
}

func coordinatorClient(ca string) (*http.Client, error) {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if ca != "" {
		certs, err := x509.SystemCertPool()
		if err != nil {
			return nil, err
		}
		pem, err := os.ReadFile(ca)
		if err != nil {
			return nil, err
		}
		if !certs.AppendCertsFromPEM(pem) {
			return nil, errors.New("trusted CA file contains no certificates")
		}
		transport.TLSClientConfig = &tls.Config{RootCAs: certs, MinVersion: tls.VersionTLS12}
	}
	return &http.Client{
		Timeout: 15 * time.Second, Transport: transport,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	}, nil
}

func runHTTP(ctx context.Context, listener net.Listener, handler http.Handler, cert, key string) error {
	server := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute,
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
			_ = server.Close()
		case <-done:
		}
	}()
	log.Printf("Listening on %s", listener.Addr())
	var err error
	if cert != "" {
		err = server.ServeTLS(listener, cert, key)
	} else {
		err = server.Serve(listener)
	}
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
