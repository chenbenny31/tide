package agent

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"tide/internal/agent/testutil"
	"tide/internal/api"
	"tide/internal/config"
)

// ---------- helpers ----------

func testConfig(schedulers ...string) config.Config {
	cfg := config.Config{
		Cluster: config.Cluster{
			Nodes: []config.NodeEntry{{ID: "node-a", HTTP: "agent-a:8201", Slots: 2}},
		},
		Agent: config.Agent{HeartbeatIntervalMs: 3600000, ReplicaStartMs: 20},
		Sim:   config.Sim{MaxActiveSeqs: 4},
	}
	for i, addr := range schedulers {
		cfg.Cluster.Schedulers = append(cfg.Cluster.Schedulers,
			config.SchedulerEntry{ID: "s" + strconv.Itoa(i+1), HTTP: addr})
	}
	return cfg
}

type harness struct {
	a       *Agent
	engines *testutil.Engines
	srv     *httptest.Server
}

func newHarness(t *testing.T, tokenDelay time.Duration, schedulers ...string) *harness {
	t.Helper()
	factory, engines := testutil.NewFactory(tokenDelay, 4)
	a := New(testConfig(schedulers...), "node-a", factory, slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(a.Handler())
	t.Cleanup(srv.Close)
	return &harness{a: a, engines: engines, srv: srv}
}

func (h *harness) put(t *testing.T, id string, gen uint64, slot int) (int, api.ErrorBody) {
	t.Helper()
	body, _ := json.Marshal(api.ApplyBindingRequest{Generation: gen, Slot: slot})
	req, _ := http.NewRequest(http.MethodPut, h.srv.URL+"/v1/replicas/"+id, bytes.NewReader(body))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var eb api.ErrorBody
	if resp.StatusCode != http.StatusOK {
		json.NewDecoder(resp.Body).Decode(&eb)
	}
	return resp.StatusCode, eb
}

// generate posts a request; genHeader "" leaves the header out.
func (h *harness) generate(ctx context.Context, t *testing.T, id, genHeader string, out int) *http.Response {
	t.Helper()
	body, _ := json.Marshal(api.GenerateRequest{RequestID: "req-1", InputTokens: 10, OutputTokens: out})
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, h.srv.URL+"/v1/replicas/"+id+"/generate", bytes.NewReader(body))
	if genHeader != "" {
		req.Header.Set(api.HeaderGeneration, genHeader)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func (h *harness) entry(id string) (uint64, string, bool) {
	h.a.mu.Lock()
	defer h.a.mu.Unlock()
	e := h.a.replicas[id]
	if e == nil {
		return 0, "", false
	}
	return e.generation, e.state, true
}

// readEvents reads SSE events until the stream ends and returns their names.
func readEvents(t *testing.T, r io.Reader) []string {
	t.Helper()
	var names []string
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		if name, ok := strings.CutPrefix(sc.Text(), "event: "); ok {
			names = append(names, name)
		}
	}
	return names
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---------- PUT /v1/replicas/{id} ----------

func TestAgentApplyBindingIdempotent(t *testing.T) {
	h := newHarness(t, time.Millisecond)
	gate := make(chan struct{})
	h.a.startDelay = func() { <-gate }

	// two PUTs for the same generation while the replica is starting
	var wg sync.WaitGroup
	codes := make([]int, 2)
	for i := range codes {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			codes[i], _ = h.put(t, "r-0001", 1, 0)
		}(i)
	}
	waitFor(t, "replica starting", func() bool {
		_, state, ok := h.entry("r-0001")
		return ok && state == stateStarting
	})
	if running := h.a.running(); len(running) != 1 || running[0].Generation != 1 {
		t.Fatalf("heartbeat view while starting = %+v, want r-0001 gen 1", running)
	}
	close(gate)
	wg.Wait()

	if codes[0] != http.StatusOK || codes[1] != http.StatusOK {
		t.Fatalf("concurrent PUT codes = %v, want both 200", codes)
	}
	if n := len(h.engines.Built("r-0001")); n != 1 {
		t.Fatalf("engines built = %d, want 1", n)
	}
	if code, _ := h.put(t, "r-0001", 1, 0); code != http.StatusOK {
		t.Fatalf("PUT on a running replica = %d, want 200", code)
	}
	if gen, state, _ := h.entry("r-0001"); gen != 1 || state != stateRunning {
		t.Fatalf("entry = gen %d %s, want gen 1 running", gen, state)
	}
}

func TestAgentRejectsOlderGeneration(t *testing.T) {
	h := newHarness(t, time.Millisecond)
	if code, _ := h.put(t, "r-0001", 2, 0); code != http.StatusOK {
		t.Fatalf("PUT gen 2 = %d", code)
	}
	code, eb := h.put(t, "r-0001", 1, 0)
	if code != http.StatusConflict || eb.Code != api.ErrStaleGeneration {
		t.Fatalf("PUT gen 1 = %d %s, want 409 stale_generation", code, eb.Code)
	}
	if gen, _, _ := h.entry("r-0001"); gen != 2 {
		t.Fatalf("generation = %d after a stale PUT, want 2", gen)
	}
	if code, eb := h.put(t, "r-0001", 3, 5); code != http.StatusBadRequest || eb.Code != api.ErrBadRequest {
		t.Fatalf("slot 5 on a 2-slot node = %d %s, want 400 bad_request", code, eb.Code)
	}
}

func TestAgentReplacesOnNewerGeneration(t *testing.T) {
	h := newHarness(t, 20*time.Millisecond)
	if code, _ := h.put(t, "r-0001", 1, 0); code != http.StatusOK {
		t.Fatalf("PUT gen 1 = %d", code)
	}
	// a long stream on generation 1
	resp := h.generate(context.Background(), t, "r-0001", "1", 1000)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("generate = %d", resp.StatusCode)
	}

	if code, _ := h.put(t, "r-0001", 2, 1); code != http.StatusOK {
		t.Fatalf("PUT gen 2 = %d", code)
	}
	events := readEvents(t, resp.Body)
	if len(events) == 0 || events[len(events)-1] != api.EventError {
		t.Fatalf("old stream events end with %v, want error", events)
	}

	built := h.engines.Built("r-0001")
	if len(built) != 2 || !built[0].Stopped() || built[1].Stopped() {
		t.Fatalf("want the gen-1 engine stopped and a fresh gen-2 engine")
	}
	if gen, state, _ := h.entry("r-0001"); gen != 2 || state != stateRunning {
		t.Fatalf("entry = gen %d %s, want gen 2 running", gen, state)
	}
}

// ---------- POST /v1/replicas/{id}/generate ----------

func TestAgentGenerateStaleGeneration409(t *testing.T) {
	h := newHarness(t, time.Millisecond)
	if code, _ := h.put(t, "r-0001", 2, 0); code != http.StatusOK {
		t.Fatalf("PUT gen 2 = %d", code)
	}
	ctx := context.Background()

	cases := []struct {
		label, id, gen string
		want           int
	}{
		{"stale", "r-0001", "1", http.StatusConflict},
		{"no-header", "r-0001", "", http.StatusBadRequest},
		{"bad-header", "r-0001", "two", http.StatusBadRequest},
		{"unknown", "r-0009", "2", http.StatusNotFound},
	}
	for _, c := range cases {
		resp := h.generate(ctx, t, c.id, c.gen, 3)
		resp.Body.Close()
		if resp.StatusCode != c.want {
			t.Fatalf("%s: status %d, want %d", c.label, resp.StatusCode, c.want)
		}
	}

	resp := h.generate(ctx, t, "r-0001", "2", 3)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("current generation: status %d type %q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	if got := strings.Join(readEvents(t, resp.Body), " "); got != "token token token done" {
		t.Fatalf("events = %q, want three tokens then done", got)
	}
}

func TestAgentCancelOnClientDisconnect(t *testing.T) {
	h := newHarness(t, 20*time.Millisecond)
	if code, _ := h.put(t, "r-0001", 1, 0); code != http.StatusOK {
		t.Fatalf("PUT = %d", code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	resp := h.generate(ctx, t, "r-0001", "1", 1000)
	defer resp.Body.Close()

	// read the first token, then hang up
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() && !strings.HasPrefix(sc.Text(), "data:") {
	}
	cancel()

	eng := h.engines.Built("r-0001")[0]
	waitFor(t, "seq.Cancel after disconnect", func() bool { return eng.Cancels() == 1 })
	if eng.Stats().Active != 0 {
		t.Fatalf("active = %d after cancel, want 0", eng.Stats().Active)
	}
}

func TestAgentGenerateCapacity429(t *testing.T) {
	h := newHarness(t, 20*time.Millisecond)
	if code, _ := h.put(t, "r-0001", 1, 0); code != http.StatusOK {
		t.Fatalf("PUT = %d", code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for i := 0; i < 4; i++ {
		resp := h.generate(ctx, t, "r-0001", "1", 1000)
		defer resp.Body.Close()
	}
	resp := h.generate(ctx, t, "r-0001", "1", 3)
	defer resp.Body.Close()
	var eb api.ErrorBody
	json.NewDecoder(resp.Body).Decode(&eb)
	if resp.StatusCode != http.StatusTooManyRequests || eb.Code != api.ErrCapacity {
		t.Fatalf("fifth request: %d %s, want 429 capacity", resp.StatusCode, eb.Code)
	}
}

// ---------- heartbeat loop ----------

// fakeScheduler answers heartbeats with a fixed status, error body and release list.
type fakeScheduler struct {
	mu     sync.Mutex
	status int
	body   any
	beats  []api.HeartbeatRequest
	srv    *httptest.Server
}

func newFakeScheduler(t *testing.T, status int, body any) *fakeScheduler {
	f := &fakeScheduler{status: status, body: body}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathHeartbeat, func(w http.ResponseWriter, r *http.Request) {
		var hb api.HeartbeatRequest
		json.NewDecoder(r.Body).Decode(&hb)
		f.mu.Lock()
		f.beats = append(f.beats, hb)
		f.mu.Unlock()
		writeJSON(w, f.status, f.body)
	})
	f.srv = httptest.NewServer(mux)
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeScheduler) addr() string { return strings.TrimPrefix(f.srv.URL, "http://") }

func (f *fakeScheduler) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.beats)
}

func TestAgentHeartbeatFollows421AndReleases(t *testing.T) {
	leader := newFakeScheduler(t, http.StatusOK, api.HeartbeatResponse{
		Release: []api.RunningReplica{{ReplicaID: "r-0001", Generation: 1}, {ReplicaID: "r-0002", Generation: 9}},
	})
	follower := newFakeScheduler(t, http.StatusMisdirectedRequest, api.ErrorBody{
		Code: api.ErrNotLeader, LeaderHTTP: leader.addr(),
	})
	h := newHarness(t, time.Millisecond, follower.addr(), leader.addr())
	h.put(t, "r-0001", 1, 0)
	h.put(t, "r-0002", 1, 1)

	h.a.heartbeatOnce(context.Background())

	if follower.count() != 1 || leader.count() != 1 {
		t.Fatalf("heartbeats: follower %d leader %d, want 1 and 1", follower.count(), leader.count())
	}
	if got := leader.beats[0].Running; len(got) != 2 || got[0].ReplicaID != "r-0001" {
		t.Fatalf("running in heartbeat = %+v", got)
	}
	if _, _, ok := h.entry("r-0001"); ok {
		t.Fatal("r-0001 gen 1 was released but is still registered")
	}
	if gen, _, ok := h.entry("r-0002"); !ok || gen != 1 {
		t.Fatal("r-0002 released with gen 9 must stay (only an exact generation is released)")
	}
	if h.a.guess != leader.addr() {
		t.Fatalf("guess = %s, want the leader hint", h.a.guess)
	}
}

func TestAgentHeartbeatMovesGuessOnError(t *testing.T) {
	down := newFakeScheduler(t, http.StatusServiceUnavailable, api.ErrorBody{Code: api.ErrNoQuorum})
	other := newFakeScheduler(t, http.StatusOK, api.HeartbeatResponse{Release: []api.RunningReplica{}})
	h := newHarness(t, time.Millisecond, down.addr(), other.addr())

	h.a.heartbeatOnce(context.Background())
	if h.a.guess != other.addr() || other.count() != 0 {
		t.Fatalf("after 503: guess %s, other got %d beats; want the next scheduler, no resend", h.a.guess, other.count())
	}
	h.a.heartbeatOnce(context.Background())
	if other.count() != 1 {
		t.Fatalf("next tick did not reach the next scheduler")
	}
}
