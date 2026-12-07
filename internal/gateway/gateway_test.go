package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/sim"
	"tide/internal/sse"
)

// ---------- helpers ----------

func testConfig(policy string, schedulers ...string) config.Config {
	var cfg config.Config
	for i, s := range schedulers {
		cfg.Cluster.Schedulers = append(cfg.Cluster.Schedulers,
			config.SchedulerEntry{ID: "s" + strconv.Itoa(i+1), HTTP: s})
	}
	cfg.Gateway = config.Gateway{
		Policy:                   policy,
		Seed:                     42,
		CatalogRefreshMs:         500,
		CatalogMaxStalenessMs:    2000,
		RequestDeadlineMs:        60000,
		UpstreamConnectTimeoutMs: 2000,
	}
	return cfg
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func hostport(srv *httptest.Server) string { return strings.TrimPrefix(srv.URL, "http://") }

// fakeAgent is an httptest agent built on sse.Writer (§14). Its behaviour is a
// handler for the generate path; it counts calls and records the last request.
type fakeAgent struct {
	srv   *httptest.Server
	calls atomic.Int64

	mu       sync.Mutex
	lastHdr  http.Header
	lastBody []byte
	lastID   string
}

func newFakeAgent(t *testing.T, behave func(w http.ResponseWriter, r *http.Request)) *fakeAgent {
	t.Helper()
	a := &fakeAgent{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathReplicaGenerate, func(w http.ResponseWriter, r *http.Request) {
		a.calls.Add(1)
		body, _ := io.ReadAll(r.Body)
		a.mu.Lock()
		a.lastHdr, a.lastBody, a.lastID = r.Header.Clone(), body, r.PathValue("replica_id")
		a.mu.Unlock()
		r.Body = io.NopCloser(bytes.NewReader(body))
		behave(w, r)
	})
	a.srv = httptest.NewServer(mux)
	t.Cleanup(a.srv.Close)
	return a
}

func (a *fakeAgent) addr() string { return hostport(a.srv) }

// streamTokens answers 200 and sends the request's output_tokens tokens, then done.
func streamTokens(delay time.Duration) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, r *http.Request) {
		var req api.GenerateRequest
		json.NewDecoder(r.Body).Decode(&req)
		sw, err := sse.NewWriter(w)
		if err != nil {
			return
		}
		for i := 0; i < req.OutputTokens; i++ {
			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-r.Context().Done():
					return
				}
			}
			sw.Send(api.EventToken, api.TokenEvent{Index: i})
		}
		sw.Send(api.EventDone, api.DoneEvent{Tokens: req.OutputTokens, ReplicaID: r.PathValue("replica_id")})
	}
}

func answerStatus(status int, code api.ErrorCode) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		json.NewEncoder(w).Encode(api.ErrorBody{Code: code, Message: "fake"})
	}
}

func entry(id, addr string, gen uint64) api.CatalogEntry {
	return api.CatalogEntry{ReplicaID: id, NodeID: "node-" + id, Addr: addr, Generation: gen}
}

func staticGateway(t *testing.T, cfg config.Config, entries ...api.CatalogEntry) (*Gateway, *httptest.Server) {
	t.Helper()
	g := New(cfg, quietLog())
	g.UseStaticCatalog(api.CatalogResponse{Replicas: entries})
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(srv.Close)
	return g, srv
}

var reqSeq atomic.Int64

func genReq(out int) api.GenerateRequest {
	return api.GenerateRequest{
		RequestID:    "az-" + strconv.FormatInt(reqSeq.Add(1), 10),
		InputTokens:  100,
		OutputTokens: out,
	}
}

func post(t *testing.T, gw *httptest.Server, req any) *http.Response {
	t.Helper()
	b, _ := json.Marshal(req)
	resp, err := http.Post(gw.URL+api.PathGenerate, "application/json", bytes.NewReader(b))
	if err != nil {
		t.Fatalf("POST /v1/generate: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

type streamResult struct {
	tokens    int
	final     string
	finalData []byte
}

func readStream(t *testing.T, resp *http.Response) streamResult {
	t.Helper()
	var res streamResult
	rd := sse.NewReader(resp.Body)
	for {
		ev, data, err := rd.Next()
		if err != nil {
			t.Fatalf("stream ended without done or error after %d tokens: %v", res.tokens, err)
		}
		switch ev {
		case api.EventToken:
			var tok api.TokenEvent
			if json.Unmarshal(data, &tok) != nil || tok.Index != res.tokens {
				t.Fatalf("token %d: %s", res.tokens, data)
			}
			res.tokens++
		case api.EventDone, api.EventError:
			res.final, res.finalData = ev, data
			if _, _, err := rd.Next(); err != io.EOF {
				t.Fatalf("data after the final event: %v", err)
			}
			return res
		}
	}
}

func errorCode(t *testing.T, resp *http.Response) api.ErrorCode {
	t.Helper()
	var eb api.ErrorBody
	if err := json.NewDecoder(resp.Body).Decode(&eb); err != nil {
		t.Fatalf("status %d without an ErrorBody: %v", resp.StatusCode, err)
	}
	return eb.Code
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// ---------- routing ----------

func TestGatewayRandomCoversAllReplicas(t *testing.T) {
	agent := newFakeAgent(t, streamTokens(0))
	ids := []string{"r-0001", "r-0002", "r-0003"}
	var entries []api.CatalogEntry
	for _, id := range ids {
		entries = append(entries, entry(id, agent.addr(), 1))
	}
	_, gw := staticGateway(t, testConfig(api.PolicyRandom), entries...)

	const n = 300
	counts := map[string]int{}
	for i := 0; i < n; i++ {
		resp := post(t, gw, genReq(1))
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d", resp.StatusCode)
		}
		counts[resp.Header.Get(api.HeaderReplica)]++
		if res := readStream(t, resp); res.final != api.EventDone {
			t.Fatalf("final %s", res.final)
		}
	}
	for _, id := range ids {
		// Expected 100 each; 60 is more than 4 standard deviations below.
		if counts[id] < 60 {
			t.Fatalf("replica %s got %d of %d requests: %v", id, counts[id], n, counts)
		}
	}
}

func TestGatewayLeastInflightPicksMin(t *testing.T) {
	t.Run("unit", func(t *testing.T) {
		g := New(testConfig(api.PolicyLeastInflight), quietLog())
		g.UseStaticCatalog(api.CatalogResponse{Replicas: []api.CatalogEntry{
			entry("r-0001", "a:1", 1), entry("r-0002", "a:1", 1), entry("r-0003", "a:1", 1),
		}})
		g.inflight = map[string]int{"r-0001": 2, "r-0003": 1}
		if got, _ := g.pick(); got.ReplicaID != "r-0002" {
			t.Fatalf("picked %s, want r-0002 (0 in flight)", got.ReplicaID)
		}
		// Now r-0002 and r-0003 tie at 1; ties are broken at random, so both win sometimes.
		seen := map[string]bool{}
		for i := 0; i < 200; i++ {
			got, _ := g.pick()
			seen[got.ReplicaID] = true
			g.release(got.ReplicaID)
		}
		if !seen["r-0002"] || !seen["r-0003"] || seen["r-0001"] {
			t.Fatalf("tie-break picked %v, want r-0002 and r-0003 only", seen)
		}
	})

	t.Run("held streams", func(t *testing.T) {
		hold := make(chan struct{})
		agent := newFakeAgent(t, func(w http.ResponseWriter, r *http.Request) {
			sw, _ := sse.NewWriter(w) // headers reach the client now
			select {
			case <-hold:
			case <-r.Context().Done():
				return
			}
			sw.Send(api.EventToken, api.TokenEvent{Index: 0})
			sw.Send(api.EventDone, api.DoneEvent{Tokens: 1, ReplicaID: r.PathValue("replica_id")})
		})
		g, gw := staticGateway(t, testConfig(api.PolicyLeastInflight),
			entry("r-0001", agent.addr(), 1), entry("r-0002", agent.addr(), 1))

		first := post(t, gw, genReq(1))
		second := post(t, gw, genReq(1))
		a, b := first.Header.Get(api.HeaderReplica), second.Header.Get(api.HeaderReplica)
		if a == "" || a == b {
			t.Fatalf("second request went to %q while %q was busy", b, a)
		}
		if g.Inflight(a) != 1 || g.Inflight(b) != 1 {
			t.Fatalf("inflight = %d, %d, want 1, 1", g.Inflight(a), g.Inflight(b))
		}
		close(hold)
		readStream(t, first)
		readStream(t, second)
		eventually(t, "inflight back to 0", func() bool { return g.Inflight(a) == 0 && g.Inflight(b) == 0 })
	})
}

// ---------- catalog ----------

// fakeScheduler serves GET /v1/catalog with a status chosen per call.
type fakeScheduler struct {
	srv   *httptest.Server
	calls atomic.Int64

	mu       sync.Mutex
	status   int
	leader   string
	replicas []api.CatalogEntry
}

func newFakeScheduler(t *testing.T) *fakeScheduler {
	s := &fakeScheduler{status: http.StatusOK, replicas: []api.CatalogEntry{}}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != api.PathCatalog {
			http.NotFound(w, r)
			return
		}
		s.calls.Add(1)
		s.mu.Lock()
		status, leader, reps := s.status, s.leader, s.replicas
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		switch status {
		case http.StatusOK:
			json.NewEncoder(w).Encode(api.CatalogResponse{Term: 3, Index: 9, Replicas: reps})
		case http.StatusMisdirectedRequest:
			json.NewEncoder(w).Encode(api.ErrorBody{Code: api.ErrNotLeader, Message: "x", LeaderHTTP: leader})
		default:
			json.NewEncoder(w).Encode(api.ErrorBody{Code: api.ErrNoQuorum, Message: "x"})
		}
	}))
	t.Cleanup(s.srv.Close)
	return s
}

func (s *fakeScheduler) set(status int, leader string, reps ...api.CatalogEntry) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status, s.leader = status, leader
	if reps != nil {
		s.replicas = reps
	}
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *fakeClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func TestGatewayStaleCatalog503(t *testing.T) {
	agent := newFakeAgent(t, streamTokens(0))
	sched := newFakeScheduler(t)
	sched.set(http.StatusOK, "", entry("r-0001", agent.addr(), 1))

	clock := &fakeClock{t: time.Unix(1000, 0)}
	g := New(testConfig(api.PolicyLeastInflight, hostport(sched.srv)), quietLog())
	g.now = clock.now
	gw := httptest.NewServer(g.Handler())
	defer gw.Close()

	// Before any successful refresh the catalog is unusable.
	if resp := post(t, gw, genReq(1)); resp.StatusCode != 503 || errorCode(t, resp) != api.ErrCatalogUnavailable {
		t.Fatalf("before first refresh: %d", resp.StatusCode)
	}

	g.refreshOnce(context.Background())
	if resp := post(t, gw, genReq(1)); resp.StatusCode != 200 {
		t.Fatalf("fresh catalog: status %d", resp.StatusCode)
	}

	// The scheduler stops answering. At exactly 2 s the catalog is still usable.
	sched.set(http.StatusServiceUnavailable, "")
	clock.add(1500 * time.Millisecond)
	g.refreshOnce(context.Background())
	clock.add(500 * time.Millisecond)
	if resp := post(t, gw, genReq(1)); resp.StatusCode != 200 {
		t.Fatalf("catalog 2.0 s old: status %d, want 200", resp.StatusCode)
	}
	clock.add(time.Millisecond)
	resp := post(t, gw, genReq(1))
	if resp.StatusCode != 503 || errorCode(t, resp) != api.ErrCatalogUnavailable {
		t.Fatalf("catalog 2.001 s old: status %d, want 503 catalog_unavailable", resp.StatusCode)
	}
	if age := g.catalogAge(); age < 2.0 {
		t.Fatalf("catalog age gauge = %v", age)
	}

	// Recovery: one good refresh makes it usable again.
	sched.set(http.StatusOK, "")
	g.refreshOnce(context.Background()) // guess advanced off the only scheduler and wrapped back
	if resp := post(t, gw, genReq(1)); resp.StatusCode != 200 {
		t.Fatalf("after recovery: status %d", resp.StatusCode)
	}
}

func TestGatewayEmptyCatalog503(t *testing.T) {
	_, gw := staticGateway(t, testConfig(api.PolicyRandom))
	resp := post(t, gw, genReq(1))
	if resp.StatusCode != 503 || errorCode(t, resp) != api.ErrNoReadyReplica {
		t.Fatalf("status %d, want 503 no_ready_replica", resp.StatusCode)
	}

	sched := newFakeScheduler(t) // live catalog that is fresh but empty
	g := New(testConfig(api.PolicyRandom, hostport(sched.srv)), quietLog())
	g.refreshOnce(context.Background())
	gw2 := httptest.NewServer(g.Handler())
	defer gw2.Close()
	resp = post(t, gw2, genReq(1))
	if resp.StatusCode != 503 || errorCode(t, resp) != api.ErrNoReadyReplica {
		t.Fatalf("live empty catalog: status %d, want 503 no_ready_replica", resp.StatusCode)
	}
}

func TestGatewayFollows421(t *testing.T) {
	s1, s2, s3 := newFakeScheduler(t), newFakeScheduler(t), newFakeScheduler(t)
	want := entry("r-0001", "agent-a:8201", 4)
	s1.set(http.StatusMisdirectedRequest, hostport(s2.srv))
	s2.set(http.StatusOK, "", want)
	g := New(testConfig(api.PolicyRandom, hostport(s1.srv), hostport(s2.srv), hostport(s3.srv)), quietLog())

	// 421 with a hint: switch to the hint and retry once, in the same refresh.
	g.refreshOnce(context.Background())
	if s1.calls.Load() != 1 || s2.calls.Load() != 1 {
		t.Fatalf("calls s1=%d s2=%d, want 1 and 1", s1.calls.Load(), s2.calls.Load())
	}
	if g.leaderGuess() != hostport(s2.srv) {
		t.Fatalf("guess = %s, want s2", g.leaderGuess())
	}
	if got, code := g.pick(); code != "" || got != want {
		t.Fatalf("catalog not loaded from the hinted leader: %+v %s", got, code)
	}
	g.release(want.ReplicaID)

	// The next refresh goes straight to s2.
	g.refreshOnce(context.Background())
	if s1.calls.Load() != 1 || s2.calls.Load() != 2 {
		t.Fatalf("second refresh: s1=%d s2=%d", s1.calls.Load(), s2.calls.Load())
	}

	// 421 without a hint: move to the next scheduler in config order (s3) next tick.
	s2.set(http.StatusMisdirectedRequest, "")
	g.refreshOnce(context.Background())
	if g.leaderGuess() != hostport(s3.srv) || s3.calls.Load() != 0 {
		t.Fatalf("after hintless 421: guess %s, s3 calls %d", g.leaderGuess(), s3.calls.Load())
	}
	g.refreshOnce(context.Background())
	if s3.calls.Load() != 1 {
		t.Fatalf("s3 calls = %d, want 1", s3.calls.Load())
	}

	// An unreachable leader also advances the guess, wrapping to s1.
	s3.srv.Close()
	g.refreshOnce(context.Background())
	if g.leaderGuess() != hostport(s1.srv) {
		t.Fatalf("after unreachable s3: guess %s, want s1", g.leaderGuess())
	}
}

func TestGatewayRunRefreshesAndStops(t *testing.T) {
	sched := newFakeScheduler(t)
	sched.set(http.StatusOK, "", entry("r-0001", "x:1", 1))
	cfg := testConfig(api.PolicyRandom, hostport(sched.srv))
	cfg.Gateway.CatalogRefreshMs = 10
	g := New(cfg, quietLog())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error)
	go func() { done <- g.Run(ctx) }()
	eventually(t, "three refreshes", func() bool { return sched.calls.Load() >= 3 })
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
}

// ---------- proxying ----------

func TestGatewayStatusMapping(t *testing.T) {
	cases := []struct {
		name     string
		upstream func(http.ResponseWriter, *http.Request)
		status   int
		code     api.ErrorCode
	}{
		{"429 capacity", answerStatus(429, api.ErrCapacity), 429, api.ErrCapacity},
		{"409 stale generation", answerStatus(409, api.ErrStaleGeneration), 503, api.ErrStaleGeneration},
		{"404 unknown replica", answerStatus(404, api.ErrUnknownReplica), 503, api.ErrUnknownReplica},
		{"400 bad request", answerStatus(400, api.ErrBadRequest), 400, api.ErrBadRequest},
		{"500 other status", answerStatus(500, "boom"), 502, api.ErrUpstreamUnreachable},
		{"503 other status", answerStatus(503, "x"), 502, api.ErrUpstreamUnreachable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			agent := newFakeAgent(t, tc.upstream)
			g, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", agent.addr(), 1))
			resp := post(t, gw, genReq(2))
			if resp.StatusCode != tc.status {
				t.Fatalf("status %d, want %d", resp.StatusCode, tc.status)
			}
			if code := errorCode(t, resp); code != tc.code {
				t.Fatalf("code %s, want %s", code, tc.code)
			}
			if g.Inflight("r-0001") != 0 {
				t.Fatal("inflight not released")
			}
		})
	}

	t.Run("200 streams", func(t *testing.T) {
		agent := newFakeAgent(t, streamTokens(0))
		_, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0002", agent.addr(), 1))
		resp := post(t, gw, genReq(3))
		if resp.StatusCode != 200 || resp.Header.Get(api.HeaderReplica) != "r-0002" ||
			resp.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("status %d headers %v", resp.StatusCode, resp.Header)
		}
		res := readStream(t, resp)
		var done api.DoneEvent
		json.Unmarshal(res.finalData, &done)
		if res.tokens != 3 || res.final != api.EventDone || done != (api.DoneEvent{Tokens: 3, ReplicaID: "r-0002"}) {
			t.Fatalf("stream %+v %s", res, res.finalData)
		}
	})

	t.Run("connection refused", func(t *testing.T) {
		ln, _ := net.Listen("tcp", "127.0.0.1:0")
		dead := ln.Addr().String()
		ln.Close()
		_, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", dead, 1))
		resp := post(t, gw, genReq(1))
		if resp.StatusCode != 502 || errorCode(t, resp) != api.ErrUpstreamUnreachable {
			t.Fatalf("status %d, want 502", resp.StatusCode)
		}
	})

	t.Run("dial timeout", func(t *testing.T) {
		cfg := testConfig(api.PolicyRandom)
		cfg.Gateway.UpstreamConnectTimeoutMs = 50
		g := New(cfg, quietLog())
		g.UseStaticCatalog(api.CatalogResponse{Replicas: []api.CatalogEntry{entry("r-0001", "10.0.0.1:1", 1)}})
		g.dial = func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done() // a host that never answers the SYN
			return nil, ctx.Err()
		}
		gw := httptest.NewServer(g.Handler())
		defer gw.Close()
		start := time.Now()
		resp := post(t, gw, genReq(1))
		if resp.StatusCode != 502 || errorCode(t, resp) != api.ErrUpstreamUnreachable {
			t.Fatalf("status %d, want 502", resp.StatusCode)
		}
		if el := time.Since(start); el > time.Second {
			t.Fatalf("took %v; the connect timeout is 50 ms", el)
		}
	})
}

func TestGatewayForwardsRequest(t *testing.T) {
	agent := newFakeAgent(t, streamTokens(0))
	_, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0009", agent.addr(), 7))
	req := api.GenerateRequest{RequestID: "az-000123", InputTokens: 55, OutputTokens: 2, MaxNewTokens: 0}
	readStream(t, post(t, gw, req))

	agent.mu.Lock()
	defer agent.mu.Unlock()
	if agent.lastID != "r-0009" {
		t.Fatalf("path replica id %q", agent.lastID)
	}
	if agent.lastHdr.Get(api.HeaderGeneration) != "7" || agent.lastHdr.Get(api.HeaderRequestID) != "az-000123" {
		t.Fatalf("headers %v", agent.lastHdr)
	}
	var got api.GenerateRequest
	if err := json.Unmarshal(agent.lastBody, &got); err != nil || got != req {
		t.Fatalf("body %s", agent.lastBody)
	}
}

func TestGatewayBadRequest400(t *testing.T) {
	agent := newFakeAgent(t, streamTokens(0))
	_, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", agent.addr(), 1))
	for name, body := range map[string]any{
		"empty request_id": api.GenerateRequest{InputTokens: 1, OutputTokens: 1},
		"zero input":       api.GenerateRequest{RequestID: "a", InputTokens: 0, OutputTokens: 1},
		"zero output":      api.GenerateRequest{RequestID: "a", InputTokens: 1, OutputTokens: 0},
		"not json":         json.RawMessage(`{"request_id": `),
	} {
		resp := post(t, gw, body)
		if resp.StatusCode != 400 || errorCode(t, resp) != api.ErrBadRequest {
			t.Errorf("%s: status %d, want 400 bad_request", name, resp.StatusCode)
		}
	}
	if n := agent.calls.Load(); n != 0 {
		t.Fatalf("bad requests reached the agent %d times", n)
	}
}

func TestGatewayDeadlineMidStream(t *testing.T) {
	upstreamCancelled := make(chan struct{})
	agent := newFakeAgent(t, func(w http.ResponseWriter, r *http.Request) {
		sw, _ := sse.NewWriter(w)
		sw.Send(api.EventToken, api.TokenEvent{Index: 0})
		<-r.Context().Done() // never finishes on its own
		close(upstreamCancelled)
	})
	cfg := testConfig(api.PolicyRandom)
	cfg.Gateway.RequestDeadlineMs = 200
	g, gw := staticGateway(t, cfg, entry("r-0001", agent.addr(), 1))

	start := time.Now()
	resp := post(t, gw, genReq(10))
	if resp.StatusCode != 200 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	res := readStream(t, resp)
	elapsed := time.Since(start)
	var ee api.ErrorEvent
	json.Unmarshal(res.finalData, &ee)
	if res.tokens != 1 || res.final != api.EventError || ee.Code != api.ErrDeadlineExceeded {
		t.Fatalf("stream %+v %s, want 1 token then error deadline_exceeded", res, res.finalData)
	}
	if elapsed < 200*time.Millisecond || elapsed > 2*time.Second {
		t.Fatalf("ended after %v, deadline is 200 ms", elapsed)
	}
	select {
	case <-upstreamCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream request was not cancelled")
	}
	eventually(t, "inflight released", func() bool { return g.Inflight("r-0001") == 0 })
}

func TestGatewayStreamBrokenWhenUpstreamEndsEarly(t *testing.T) {
	agent := newFakeAgent(t, func(w http.ResponseWriter, _ *http.Request) {
		sw, _ := sse.NewWriter(w)
		sw.Send(api.EventToken, api.TokenEvent{Index: 0})
		sw.Send(api.EventToken, api.TokenEvent{Index: 1})
		// agent dies: the connection closes without done
	})
	_, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", agent.addr(), 1))
	res := readStream(t, post(t, gw, genReq(5)))
	var ee api.ErrorEvent
	json.Unmarshal(res.finalData, &ee)
	if res.tokens != 2 || res.final != api.EventError || ee.Code != api.ErrStreamBroken {
		t.Fatalf("stream %+v %s, want 2 tokens then stream_broken", res, res.finalData)
	}
}

func TestGatewayRelaysUpstreamError(t *testing.T) {
	agent := newFakeAgent(t, func(w http.ResponseWriter, _ *http.Request) {
		sw, _ := sse.NewWriter(w)
		sw.Send(api.EventToken, api.TokenEvent{Index: 0})
		sw.Send(api.EventError, api.ErrorEvent{Code: api.ErrStreamBroken, Message: "replica stopped"})
	})
	_, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", agent.addr(), 1))
	res := readStream(t, post(t, gw, genReq(5)))
	if res.tokens != 1 || res.final != api.EventError || !strings.Contains(string(res.finalData), "replica stopped") {
		t.Fatalf("stream %+v %s", res, res.finalData)
	}
}

func TestGatewayNeverRetries(t *testing.T) {
	full := newFakeAgent(t, answerStatus(429, api.ErrCapacity))
	ok := newFakeAgent(t, streamTokens(0))
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	dead := ln.Addr().String()
	ln.Close()
	_, gw := staticGateway(t, testConfig(api.PolicyRandom),
		entry("r-0001", full.addr(), 1), entry("r-0002", ok.addr(), 1), entry("r-0003", dead, 1))

	const n = 60
	byStatus := map[int]int{}
	for i := 0; i < n; i++ {
		resp := post(t, gw, genReq(1))
		byStatus[resp.StatusCode]++
		if resp.StatusCode == 200 {
			readStream(t, resp)
		}
	}
	// Each request made exactly one upstream attempt: a 429 or a dead replica is
	// answered as is, never re-sent to the healthy one.
	if got := int(full.calls.Load()); got != byStatus[429] {
		t.Fatalf("full agent calls %d, 429 answers %d", got, byStatus[429])
	}
	if got := int(ok.calls.Load()); got != byStatus[200] {
		t.Fatalf("healthy agent calls %d, 200 answers %d: a failed request was retried", got, byStatus[200])
	}
	if byStatus[429] == 0 || byStatus[502] == 0 || byStatus[200]+byStatus[429]+byStatus[502] != n {
		t.Fatalf("statuses %v", byStatus)
	}
}

func TestGatewayClientDisconnectCancelsUpstream(t *testing.T) {
	upstreamCancelled := make(chan struct{})
	agent := newFakeAgent(t, func(w http.ResponseWriter, r *http.Request) {
		sw, _ := sse.NewWriter(w)
		sw.Send(api.EventToken, api.TokenEvent{Index: 0})
		<-r.Context().Done()
		close(upstreamCancelled)
	})
	g, gw := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", agent.addr(), 1))

	ctx, cancel := context.WithCancel(context.Background())
	b, _ := json.Marshal(genReq(10))
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+api.PathGenerate, bytes.NewReader(b))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if ev, _, err := sse.NewReader(resp.Body).Next(); err != nil || ev != api.EventToken {
		t.Fatalf("first event %q %v", ev, err)
	}
	cancel()
	resp.Body.Close()
	select {
	case <-upstreamCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("client disconnect did not cancel the upstream request")
	}
	eventually(t, "inflight released", func() bool { return g.Inflight("r-0001") == 0 })
}

func TestGatewayMetrics(t *testing.T) {
	agent := newFakeAgent(t, streamTokens(0))
	_, gw := staticGateway(t, testConfig(api.PolicyLeastInflight), entry("r-0001", agent.addr(), 1))
	readStream(t, post(t, gw, genReq(2)))
	post(t, gw, api.GenerateRequest{})

	resp, err := http.Get(gw.URL + api.PathMetrics)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, want := range []string{
		`tide_gateway_requests_total{outcome="success",policy="least_inflight"} 1`,
		`tide_gateway_requests_total{outcome="bad_request_400",policy="least_inflight"} 1`,
		`tide_gateway_inflight{replica_id="r-0001"} 0`,
		`tide_gateway_catalog_replicas 1`,
		`tide_gateway_catalog_age_seconds 0`,
		`tide_gateway_ttft_seconds_count{policy="least_inflight"} 1`,
		`go_goroutines`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

// ---------- end to end with the real engine ----------

// simAgent is a minimal stand-in for WS1's agent: one sim.Engine per replica,
// the generation check, the 429 mapping and SSE copy of §8, built on sse.Writer.
func simAgent(t *testing.T, gens map[string]uint64, cfg config.Sim) *httptest.Server {
	t.Helper()
	engines := map[string]api.Engine{}
	for id := range gens {
		engines[id] = sim.New(id, cfg)
	}
	t.Cleanup(func() {
		for _, e := range engines {
			e.Stop()
		}
	})
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathReplicaGenerate, func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("replica_id")
		eng, ok := engines[id]
		if !ok {
			answerStatus(404, api.ErrUnknownReplica)(w, r)
			return
		}
		if r.Header.Get(api.HeaderGeneration) != strconv.FormatUint(gens[id], 10) {
			answerStatus(409, api.ErrStaleGeneration)(w, r)
			return
		}
		var req api.GenerateRequest
		json.NewDecoder(r.Body).Decode(&req)
		seq, err := eng.Admit(req)
		if err != nil {
			status := 400
			if api.CodeOf(err) == api.ErrCapacity {
				status = 429
			}
			answerStatus(status, api.CodeOf(err))(w, r)
			return
		}
		sw, _ := sse.NewWriter(w)
		for {
			select {
			case ev, open := <-seq.Events():
				if !open {
					return
				}
				switch ev.Kind {
				case api.EventToken:
					sw.Send(api.EventToken, api.TokenEvent{Index: ev.Index})
				case api.EventDone:
					sw.Send(api.EventDone, api.DoneEvent{Tokens: ev.Index, ReplicaID: id})
				case api.EventError:
					sw.Send(api.EventError, api.ErrorEvent{Code: ev.Code, Message: string(ev.Code)})
				}
			case <-r.Context().Done():
				seq.Cancel()
				return
			}
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestGatewayEndToEndWithSim(t *testing.T) {
	simCfg := config.Sim{
		PrefillMsPerToken: 0.06, DecodeBaseMs: 20, DecodeMsPerSeq: 2,
		MaxActiveSeqs: 4, KVBudgetTokens: 12288, MaxNewTokens: 1024, TimeScale: 0.01,
	}
	agent := simAgent(t, map[string]uint64{"r-0001": 1, "r-0002": 1}, simCfg)
	g, gw := staticGateway(t, testConfig(api.PolicyLeastInflight),
		entry("r-0001", hostport(agent), 1), entry("r-0002", hostport(agent), 1),
		entry("r-0003", hostport(agent), 1)) // not on the agent: 503 unknown_replica

	// A stale route: the agent holds generation 1, the catalog says 2.
	_, stale := staticGateway(t, testConfig(api.PolicyRandom), entry("r-0001", hostport(agent), 2))
	if resp := post(t, stale, genReq(1)); resp.StatusCode != 503 || errorCode(t, resp) != api.ErrStaleGeneration {
		t.Fatalf("stale route: status %d", resp.StatusCode)
	}

	const n = 24
	var wg sync.WaitGroup
	var mu sync.Mutex
	outcomes := map[string]int{}
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			out := 5 + i%20
			b, _ := json.Marshal(api.GenerateRequest{RequestID: "e2e-" + strconv.Itoa(i), InputTokens: 200, OutputTokens: out})
			resp, err := http.Post(gw.URL+api.PathGenerate, "application/json", bytes.NewReader(b))
			if err != nil {
				t.Errorf("post: %v", err)
				return
			}
			defer resp.Body.Close()
			key := strconv.Itoa(resp.StatusCode)
			if resp.StatusCode == 200 {
				tokens, final := 0, ""
				rd := sse.NewReader(resp.Body)
				for final == "" {
					ev, _, err := rd.Next()
					if err != nil {
						t.Errorf("request %d: stream: %v", i, err)
						return
					}
					if ev == api.EventToken {
						tokens++
					} else {
						final = ev
					}
				}
				if final != api.EventDone || tokens != out {
					t.Errorf("request %d: %d tokens then %s, want %d then done", i, tokens, final, out)
				}
				key = "200 " + resp.Header.Get(api.HeaderReplica)
			}
			mu.Lock()
			outcomes[key]++
			mu.Unlock()
		}(i)
	}
	wg.Wait()
	t.Logf("outcomes: %v", outcomes)
	if outcomes["200 r-0001"] == 0 || outcomes["200 r-0002"] == 0 {
		t.Fatalf("both replicas should serve traffic: %v", outcomes)
	}
	for k := range outcomes {
		if k != "200 r-0001" && k != "200 r-0002" && k != "429" && k != "503" {
			t.Fatalf("unexpected outcome %q: %v", k, outcomes)
		}
	}
	for _, id := range []string{"r-0001", "r-0002", "r-0003"} {
		if g.Inflight(id) != 0 {
			t.Fatalf("inflight[%s] = %d after all requests", id, g.Inflight(id))
		}
	}
}

// §13: catalog_refresh_failed is logged on change, never per tick, even while
// the guess rotates through every scheduler during an outage.
func TestGatewayRefreshFailureLoggedOnce(t *testing.T) {
	s1, s2 := newFakeScheduler(t), newFakeScheduler(t)
	s1.set(http.StatusServiceUnavailable, "")
	s2.set(http.StatusServiceUnavailable, "")
	var buf bytes.Buffer
	var mu sync.Mutex
	log := slog.New(slog.NewJSONHandler(writerFunc(func(p []byte) (int, error) {
		mu.Lock()
		defer mu.Unlock()
		return buf.Write(p)
	}), nil))
	g := New(testConfig(api.PolicyRandom, hostport(s1.srv), hostport(s2.srv)), log)
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return strings.Count(buf.String(), `"msg":"catalog_refresh_failed"`)
	}

	for i := 0; i < 10; i++ {
		g.refreshOnce(context.Background())
	}
	if n := count(); n != 2 {
		t.Fatalf("10 failed refreshes over 2 schedulers logged %d times, want 2", n)
	}
	s1.set(http.StatusOK, "")
	s2.set(http.StatusOK, "")
	g.refreshOnce(context.Background())
	s1.set(http.StatusServiceUnavailable, "")
	s2.set(http.StatusServiceUnavailable, "")
	g.refreshOnce(context.Background())
	if n := count(); n != 3 {
		t.Fatalf("a new outage after a success should log again: %d", n)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }
