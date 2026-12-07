package scheduler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"tide/internal/agent"
	agenttest "tide/internal/agent/testutil"
	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/scheduler"
	"tide/internal/scheduler/testutil"
)

// TestE2EMemstoreDesiredTwoBecomesReady (§14, WS1): a fake store, two agents with a
// fake engine and replica_start_ms = 100; both replicas are ready within 5 s.
// It then scales to 4 and checks the catalog, as in the M2 demo.
func TestE2EMemstoreDesiredTwoBecomesReady(t *testing.T) {
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	// listeners first, so the config can carry the real addresses
	schedSrv := httptest.NewUnstartedServer(nil)
	agentA := httptest.NewUnstartedServer(nil)
	agentB := httptest.NewUnstartedServer(nil)
	addr := func(s *httptest.Server) string { return s.Listener.Addr().String() }

	cfg := config.Config{
		Cluster: config.Cluster{
			Schedulers: []config.SchedulerEntry{
				{ID: "s1", HTTP: addr(schedSrv)},
				{ID: "s2", HTTP: "127.0.0.1:1"},
				{ID: "s3", HTTP: "127.0.0.1:1"},
			},
			Nodes: []config.NodeEntry{
				{ID: "node-a", HTTP: addr(agentA), Slots: 2},
				{ID: "node-b", HTTP: addr(agentB), Slots: 2},
			},
		},
		Scheduler: config.Scheduler{
			NodeLostAfterMs: 6000, DetectorIntervalMs: 1000, ReconcileIntervalMs: 500,
			DispatchTimeoutMs: 10000, DispatchRetryBackoffMs: 1000, DispatchMaxAttempts: 3,
			ApplyTimeoutMs: 5000, ReadyMissingHeartbeats: 2,
		},
		Agent: config.Agent{HeartbeatIntervalMs: 2000, ReplicaStartMs: 100},
		Sim:   config.Sim{MaxActiveSeqs: 4},
	}

	store := testutil.NewFakeStore("s1", addr(schedSrv))
	sched := scheduler.New(cfg, "s1", store, quiet)
	factory, _ := agenttest.NewFactory(time.Millisecond, 4)
	a := agent.New(cfg, "node-a", factory, quiet)
	b := agent.New(cfg, "node-b", factory, quiet)

	schedSrv.Config.Handler = sched.Handler()
	agentA.Config.Handler = a.Handler()
	agentB.Config.Handler = b.Handler()
	for _, s := range []*httptest.Server{schedSrv, agentA, agentB} {
		s.Start()
		defer s.Close()
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go sched.Run(ctx)
	go a.Run(ctx)
	go b.Run(ctx)

	base := "http://" + addr(schedSrv)
	setDesired(t, base, 2)
	cat := waitCatalog(t, base, 2, 5*time.Second)
	if cat.Replicas[0].NodeID == cat.Replicas[1].NodeID {
		t.Fatalf("two replicas on one node: %+v", cat.Replicas)
	}

	setDesired(t, base, 4)
	cat = waitCatalog(t, base, 4, 5*time.Second)
	perNode := map[string]int{}
	for _, e := range cat.Replicas {
		perNode[e.NodeID]++
	}
	if perNode["node-a"] != 2 || perNode["node-b"] != 2 {
		t.Fatalf("placement per node = %v, want 2 and 2", perNode)
	}

	// the data path works against a catalog entry
	e := cat.Replicas[0]
	body, _ := json.Marshal(api.GenerateRequest{RequestID: "e2e", InputTokens: 5, OutputTokens: 2})
	req, _ := http.NewRequest(http.MethodPost, "http://"+e.Addr+"/v1/replicas/"+e.ReplicaID+"/generate", bytes.NewReader(body))
	req.Header.Set(api.HeaderGeneration, "1")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(raw), "event: done") {
		t.Fatalf("generate on %s: status %d body %q", e.ReplicaID, resp.StatusCode, raw)
	}
}

func setDesired(t *testing.T, base string, n int) {
	t.Helper()
	body, _ := json.Marshal(api.SetDesiredRequest{Replicas: n})
	resp, err := http.Post(base+api.PathDesired, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST desired %d: status %d", n, resp.StatusCode)
	}
}

// waitCatalog polls GET /v1/catalog until it lists want ready replicas.
func waitCatalog(t *testing.T, base string, want int, limit time.Duration) api.CatalogResponse {
	t.Helper()
	deadline := time.Now().Add(limit)
	var cat api.CatalogResponse
	for time.Now().Before(deadline) {
		resp, err := http.Get(base + api.PathCatalog)
		if err == nil {
			cat = api.CatalogResponse{}
			json.NewDecoder(resp.Body).Decode(&cat)
			resp.Body.Close()
			if len(cat.Replicas) == want {
				return cat
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("catalog has %d ready replicas after %v, want %d", len(cat.Replicas), limit, want)
	return cat
}
