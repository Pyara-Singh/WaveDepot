package ferry

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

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
