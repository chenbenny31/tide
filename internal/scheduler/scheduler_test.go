package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/scheduler/testutil"
)

// ---------- helpers ----------

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// testConfig never ticks the leader loops on its own (1 h intervals);
// tests call reconcileOnce and detectOnce directly.
func testConfig() config.Config {
	return config.Config{
		Cluster: config.Cluster{
			Schedulers: []config.SchedulerEntry{
				{ID: "s1", HTTP: "s1:8101", Raft: "s1:9101"},
				{ID: "s2", HTTP: "s2:8102", Raft: "s2:9102"},
				{ID: "s3", HTTP: "s3:8103", Raft: "s3:9103"},
			},
		},
		Scheduler: config.Scheduler{
			NodeLostAfterMs:        6000,
			DetectorIntervalMs:     3600000,
			ReconcileIntervalMs:    3600000,
			DispatchTimeoutMs:      1000,
			DispatchRetryBackoffMs: 1000,
			DispatchMaxAttempts:    3,
			ApplyTimeoutMs:         5000,
			ReadyMissingHeartbeats: 2,
		},
	}
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type harness struct {
	s     *Scheduler
	store *testutil.FakeStore
	clock *fakeClock
	ctx   context.Context
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	store := testutil.NewFakeStore("s1", "s1:8101")
	<-store.LeaderCh() // drain the initial true; tests drive leadership by hand
	s := New(testConfig(), "s1", store, quietLog())
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	s.now = clock.Now
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	s.becomeLeader(ctx)
	return &harness{s: s, store: store, clock: clock, ctx: ctx}
}

func (h *harness) mustApply(t *testing.T, cmd api.Command) api.ApplyResult {
	t.Helper()
	res, err := h.store.Apply(context.Background(), cmd)
	if err != nil || !res.OK {
		t.Fatalf("apply %s: res=%+v err=%v", cmd.Type, res, err)
	}
	return res
}

func (h *harness) registerNode(t *testing.T, id, addr string, slots int) {
	h.mustApply(t, api.Command{Type: api.CmdRegisterNode, RegisterNode: &api.RegisterNodeCmd{NodeID: id, Addr: addr, Slots: slots}})
}

func (h *harness) setDesired(t *testing.T, n int) {
	h.mustApply(t, api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: n}})
}

func (h *harness) replica(id string) api.Replica {
	st, _ := h.store.LocalState()
	return st.Replicas[id]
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

// fakeAgent answers PUT /v1/replicas/{id}; status is the HTTP status it returns.
type fakeAgent struct {
	mu     sync.Mutex
	status int
	puts   int
	srv    *httptest.Server
}

func newFakeAgent(t *testing.T, status int) *fakeAgent {
	a := &fakeAgent{status: status}
	mux := http.NewServeMux()
	mux.HandleFunc("PUT "+api.PathReplica, func(w http.ResponseWriter, r *http.Request) {
		var req api.ApplyBindingRequest
		json.NewDecoder(r.Body).Decode(&req)
		a.mu.Lock()
		a.puts++
		status := a.status
		a.mu.Unlock()
		if status != http.StatusOK {
			writeError(w, status, api.ErrNoQuorum, "fake failure")
			return
		}
		writeJSON(w, http.StatusOK, api.ApplyBindingResponse{ReplicaID: r.PathValue("replica_id"), Generation: req.Generation})
	})
	a.srv = httptest.NewServer(mux)
	t.Cleanup(a.srv.Close)
	return a
}

func (a *fakeAgent) addr() string { return strings.TrimPrefix(a.srv.URL, "http://") }

func (a *fakeAgent) putCount() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.puts
}

func (a *fakeAgent) setStatus(status int) {
	a.mu.Lock()
	a.status = status
	a.mu.Unlock()
}

func postJSON(t *testing.T, h http.Handler, path string, body any) *httptest.ResponseRecorder {
	t.Helper()
	raw, _ := json.Marshal(body)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, path, bytes.NewReader(raw)))
	return rec
}

func stateWith(nodes []api.Node, bindings []api.Binding) api.ClusterState {
	st := api.NewClusterState()
	for _, n := range nodes {
		st.Nodes[n.NodeID] = n
	}
	for _, b := range bindings {
		st.Bindings[b.ReplicaID] = b
	}
	return st
}

// ---------- Place ----------

func TestPlaceFewestBindings(t *testing.T) {
	st := stateWith(
		[]api.Node{{NodeID: "node-a", Slots: 2, Status: api.NodeAlive}, {NodeID: "node-b", Slots: 2, Status: api.NodeAlive}},
		[]api.Binding{{ReplicaID: "r-0001", NodeID: "node-a", Slot: 0}},
	)
	node, slot, ok := Place(st)
	if !ok || node != "node-b" || slot != 0 {
		t.Fatalf("Place = %s/%d/%v, want node-b/0/true", node, slot, ok)
	}
}

func TestPlaceTieBreakByNodeID(t *testing.T) {
	// one binding each; node-a wins the tie and its smallest free slot is 1
	st := stateWith(
		[]api.Node{{NodeID: "node-b", Slots: 2, Status: api.NodeAlive}, {NodeID: "node-a", Slots: 2, Status: api.NodeAlive}},
		[]api.Binding{
			{ReplicaID: "r-0001", NodeID: "node-a", Slot: 0},
			{ReplicaID: "r-0002", NodeID: "node-b", Slot: 1},
		},
	)
	node, slot, ok := Place(st)
	if !ok || node != "node-a" || slot != 1 {
		t.Fatalf("Place = %s/%d/%v, want node-a/1/true", node, slot, ok)
	}
}

func TestPlaceNoFreeSlot(t *testing.T) {
	// node-a is full and node-b is lost
	st := stateWith(
		[]api.Node{{NodeID: "node-a", Slots: 2, Status: api.NodeAlive}, {NodeID: "node-b", Slots: 2, Status: api.NodeLost}},
		[]api.Binding{
			{ReplicaID: "r-0001", NodeID: "node-a", Slot: 0},
			{ReplicaID: "r-0002", NodeID: "node-a", Slot: 1},
		},
	)
	if node, slot, ok := Place(st); ok {
		t.Fatalf("Place = %s/%d/true, want no candidate", node, slot)
	}
}

// ---------- reconciler and dispatch ----------

func TestReconcileAssignsInSeqOrder(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusOK)
	h.registerNode(t, "node-a", agent.addr(), 2)
	h.registerNode(t, "node-b", agent.addr(), 2)
	h.setDesired(t, 3)

	h.s.reconcileOnce(h.ctx)

	var got []string
	for _, c := range h.store.Commands() {
		if c.Type == api.CmdAssign {
			got = append(got, c.Assign.ReplicaID+"@"+c.Assign.NodeID+"/"+string(rune('0'+c.Assign.Slot)))
		}
	}
	want := []string{"r-0001@node-a/0", "r-0002@node-b/0", "r-0003@node-a/1"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("assign order = %v, want %v", got, want)
	}
	waitFor(t, "all three replicas ready", func() bool {
		return h.replica("r-0001").Status == api.ReplicaReady &&
			h.replica("r-0002").Status == api.ReplicaReady &&
			h.replica("r-0003").Status == api.ReplicaReady
	})
}

func TestDispatchRetryThenUnassign(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusInternalServerError)
	h.registerNode(t, "node-a", agent.addr(), 2)
	h.setDesired(t, 1)

	attemptDone := func(n int) func() bool {
		return func() bool {
			h.s.mu.Lock()
			defer h.s.mu.Unlock()
			ds := h.s.tracker[dispatchKey{"r-0001", 1}]
			return agent.putCount() == n && (ds == nil || !ds.inFlight)
		}
	}

	h.s.reconcileOnce(h.ctx)
	waitFor(t, "attempt 1", attemptDone(1))

	// still inside the backoff: no new attempt
	h.clock.Advance(500 * time.Millisecond)
	h.s.reconcileOnce(h.ctx)
	time.Sleep(20 * time.Millisecond)
	if agent.putCount() != 1 {
		t.Fatalf("PUTs = %d during backoff, want 1", agent.putCount())
	}

	h.clock.Advance(600 * time.Millisecond)
	h.s.reconcileOnce(h.ctx)
	waitFor(t, "attempt 2", attemptDone(2))

	h.clock.Advance(1100 * time.Millisecond)
	h.s.reconcileOnce(h.ctx)
	waitFor(t, "attempt 3 and unassign", func() bool {
		return agent.putCount() == 3 && h.replica("r-0001").Status == api.ReplicaPending
	})

	r := h.replica("r-0001")
	st, _ := h.store.LocalState()
	if _, bound := st.Bindings["r-0001"]; bound || r.Generation != 1 {
		t.Fatalf("after unassign: replica=%+v bound=%v, want pending gen 1 with no binding", r, bound)
	}
}

func TestNewLeaderRedispatchesAssigned(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusInternalServerError)
	h.registerNode(t, "node-a", agent.addr(), 2)
	h.setDesired(t, 1)

	h.s.reconcileOnce(h.ctx)
	waitFor(t, "first attempt", func() bool { return agent.putCount() == 1 })
	waitFor(t, "first attempt recorded", func() bool {
		h.s.mu.Lock()
		defer h.s.mu.Unlock()
		ds := h.s.tracker[dispatchKey{"r-0001", 1}]
		return ds != nil && ds.attempts == 1 && !ds.inFlight
	})

	// leadership moves away and comes back: the backoff in old leader memory is gone
	agent.setStatus(http.StatusOK)
	h.store.SetLeader(false, "s2", "s2:8102")
	h.s.stepDown()
	h.store.SetLeader(true, "s1", "s1:8101")
	h.s.becomeLeader(h.ctx)

	h.s.reconcileOnce(h.ctx)
	waitFor(t, "re-dispatch and ready", func() bool {
		return agent.putCount() == 2 && h.replica("r-0001").Status == api.ReplicaReady
	})
}

// ---------- detector ----------

func TestDetectorMarksLostAfterTimeout(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusOK)
	h.registerNode(t, "node-a", agent.addr(), 2)
	h.setDesired(t, 1)
	h.s.reconcileOnce(h.ctx)
	waitFor(t, "replica ready", func() bool { return h.replica("r-0001").Status == api.ReplicaReady })

	h.s.detectOnce(h.ctx) // first sight of node-a starts its clock
	h.clock.Advance(6 * time.Second)
	h.s.detectOnce(h.ctx)
	if st, _ := h.store.LocalState(); st.Nodes["node-a"].Status != api.NodeAlive {
		t.Fatal("node-a lost at exactly node_lost_after_ms; want strictly greater")
	}

	h.clock.Advance(time.Millisecond)
	h.s.detectOnce(h.ctx)
	st, _ := h.store.LocalState()
	if st.Nodes["node-a"].Status != api.NodeLost {
		t.Fatal("node-a still alive after 6.001 s of silence")
	}
	if r := st.Replicas["r-0001"]; r.Status != api.ReplicaPending {
		t.Fatalf("replica on the lost node is %s, want pending", r.Status)
	}
}

// ---------- heartbeat handler ----------

func TestHeartbeatReleasesUnknownReplica(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusOK)
	h.registerNode(t, "node-a", agent.addr(), 2)
	h.setDesired(t, 1)
	h.s.reconcileOnce(h.ctx)
	waitFor(t, "replica ready", func() bool { return h.replica("r-0001").Status == api.ReplicaReady })

	hb := api.HeartbeatRequest{NodeID: "node-a", Addr: agent.addr(), Slots: 2, Running: []api.RunningReplica{
		{ReplicaID: "r-0001", Generation: 1}, // backed by the binding: keep
		{ReplicaID: "r-0009", Generation: 3}, // unknown replica: release
		{ReplicaID: "r-0001", Generation: 0}, // older generation of a bound replica: release
	}}
	rec := postJSON(t, h.s.Handler(), api.PathHeartbeat, hb)
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var resp api.HeartbeatResponse
	json.Unmarshal(rec.Body.Bytes(), &resp)
	want := []api.RunningReplica{{ReplicaID: "r-0001", Generation: 0}, {ReplicaID: "r-0009", Generation: 3}}
	if len(resp.Release) != 2 || resp.Release[0] != want[0] || resp.Release[1] != want[1] {
		t.Fatalf("release = %+v, want %+v", resp.Release, want)
	}

	// nothing to release is [] on the wire, never null
	hb.Running = []api.RunningReplica{{ReplicaID: "r-0001", Generation: 1}}
	rec = postJSON(t, h.s.Handler(), api.PathHeartbeat, hb)
	if !strings.Contains(rec.Body.String(), `"release":[]`) {
		t.Fatalf("empty release body = %s, want \"release\":[]", rec.Body)
	}
}

func TestHeartbeatUnassignsMissingReady(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusOK)
	h.registerNode(t, "node-a", agent.addr(), 2)
	h.setDesired(t, 1)
	h.s.reconcileOnce(h.ctx)
	waitFor(t, "replica ready", func() bool { return h.replica("r-0001").Status == api.ReplicaReady })

	send := func(running []api.RunningReplica) {
		rec := postJSON(t, h.s.Handler(), api.PathHeartbeat,
			api.HeartbeatRequest{NodeID: "node-a", Addr: agent.addr(), Slots: 2, Running: running})
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
	}
	present := []api.RunningReplica{{ReplicaID: "r-0001", Generation: 1}}

	send(nil)     // missing 1
	send(present) // reset
	send(nil)     // missing 1 again
	if h.replica("r-0001").Status != api.ReplicaReady {
		t.Fatal("unassigned before two consecutive misses")
	}
	send(nil) // missing 2
	if r := h.replica("r-0001"); r.Status != api.ReplicaPending || r.Generation != 1 {
		t.Fatalf("after two misses replica = %+v, want pending gen 1", r)
	}
}

func TestFollowerReturns421WithLeader(t *testing.T) {
	h := newHarness(t)
	h.store.SetLeader(false, "s2", "s2:8102")
	handler := h.s.Handler()

	check := func(rec *httptest.ResponseRecorder, what string) {
		t.Helper()
		var eb api.ErrorBody
		json.Unmarshal(rec.Body.Bytes(), &eb)
		if rec.Code != http.StatusMisdirectedRequest || eb.Code != api.ErrNotLeader || eb.LeaderHTTP != "s2:8102" {
			t.Fatalf("%s: status %d body %s, want 421 not_leader leader_http=s2:8102", what, rec.Code, rec.Body)
		}
	}
	check(postJSON(t, handler, api.PathHeartbeat, api.HeartbeatRequest{NodeID: "node-a", Addr: "a:1", Slots: 2}), "heartbeat")
	check(postJSON(t, handler, api.PathDesired, api.SetDesiredRequest{Replicas: 2}), "desired")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, api.PathCatalog, nil))
	check(rec, "catalog")

	// /v1/state is served by any scheduler
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, api.PathState, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("state on follower: status %d", rec.Code)
	}
}

// ---------- HTTP mapping beyond the named tests ----------

func TestDesiredAndCatalog(t *testing.T) {
	h := newHarness(t)
	agent := newFakeAgent(t, http.StatusOK)
	h.registerNode(t, "node-a", agent.addr(), 2)
	handler := h.s.Handler()

	rec := postJSON(t, handler, api.PathDesired, api.SetDesiredRequest{Replicas: 2})
	var sd api.SetDesiredResponse
	json.Unmarshal(rec.Body.Bytes(), &sd)
	if rec.Code != http.StatusOK || sd.Desired != 2 || len(sd.Created) != 2 {
		t.Fatalf("desired 2: status %d body %s", rec.Code, rec.Body)
	}
	rec = postJSON(t, handler, api.PathDesired, api.SetDesiredRequest{Replicas: 1})
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "scale_down_unsupported") {
		t.Fatalf("scale down: status %d body %s, want 409 scale_down_unsupported", rec.Code, rec.Body)
	}
	rec = postJSON(t, handler, api.PathDesired, api.SetDesiredRequest{Replicas: 2})
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"created":[]`) {
		t.Fatalf("same desired: status %d body %s, want created []", rec.Code, rec.Body)
	}

	h.s.reconcileOnce(h.ctx)
	waitFor(t, "both ready", func() bool {
		return h.replica("r-0001").Status == api.ReplicaReady && h.replica("r-0002").Status == api.ReplicaReady
	})
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, api.PathCatalog, nil))
	var cat api.CatalogResponse
	json.Unmarshal(rec.Body.Bytes(), &cat)
	if rec.Code != http.StatusOK || len(cat.Replicas) != 2 || cat.Replicas[0].ReplicaID != "r-0001" ||
		cat.Replicas[1].Addr != agent.addr() {
		t.Fatalf("catalog: status %d body %s", rec.Code, rec.Body)
	}
}
