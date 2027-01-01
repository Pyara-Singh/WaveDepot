package ferry

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

func TestAgentWithdrawsStagedReadinessAndRepairsOutput(t *testing.T) {
	coord := testCoordinator(t)
	reports := make(chan Report, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report Report
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			http.Error(w, "bad heartbeat", http.StatusBadRequest)
			return
		}
		reports <- report
		_ = json.NewEncoder(w).Encode(Assignment{ReleaseID: coord.manifest.ID})
	}))
	defer server.Close()
	a, err := NewAgent(AgentConfig{
		ID: "pilot", Site: "test-site", Ring: "pilot", Coordinator: server.URL, AgentToken: fixtureToken("pilot"),
		DataDir: t.TempDir(), Port: 8090, Poll: time.Hour, Parallel: 1, Client: server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := a.activate(ctx, coord.manifest); err != nil {
		t.Fatal(err)
	}
	active := a.current
	if err := os.WriteFile(active.chunkPath(0), []byte("sample update"), 0o600); err != nil {
		t.Fatal(err)
	}
	active.ready[0] = true
	run := func(want string) {
		t.Helper()
		if _, err := a.cycle(ctx); err != nil {
			t.Fatal(err)
		}
		if got := <-reports; got.State != want {
			t.Fatalf("heartbeat reported %s, want %s", got.State, want)
		}
	}
	run("downloading")
	run("staged")
	if err := os.Remove(active.output); err != nil {
		t.Fatal(err)
	}
	run("downloading")
	run("staged")
	if err := os.WriteFile(active.output, make([]byte, coord.manifest.Size), 0o600); err != nil {
		t.Fatal(err)
	}
	future := time.Now().Add(time.Second)
	if err := os.Chtimes(active.output, future, future); err != nil {
		t.Fatal(err)
	}
	run("downloading")
	run("staged")
}

func TestStagingHeartbeats(t *testing.T) {
	for _, trial := range []struct {
		name       string
		assignment string
		want       error
	}{
		{name: "reports while assembling", assignment: "current"},
		{name: "cancels a replaced assignment", assignment: "next", want: errAssignmentChanged},
	} {
		t.Run(trial.name, func(t *testing.T) {
			sent := make(chan struct{}, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/heartbeat" {
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					http.NotFound(w, r)
					return
				}
				_ = json.NewEncoder(w).Encode(Assignment{ReleaseID: trial.assignment})
				select {
				case sent <- struct{}{}:
				default:
				}
			}))
			defer server.Close()

			agent, err := NewAgent(AgentConfig{
				ID: "staging-test", Site: "lab", Ring: "pilot", Coordinator: server.URL, AgentToken: "test",
				DataDir: t.TempDir(), Port: 8090, Poll: 10 * time.Millisecond, Parallel: 1, Client: server.Client(),
			})
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			err = agent.stageWithHeartbeats(ctx, "current", func(ctx context.Context) error {
				if trial.want != nil {
					<-ctx.Done()
					return ctx.Err()
				}
				select {
				case <-sent:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})
			if !errors.Is(err, trial.want) {
				t.Fatalf("staging returned %v, want %v", err, trial.want)
			}
		})
	}
}
