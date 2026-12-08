package raftstore

import (
	"context"
	"encoding/json"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"tide/internal/api"
	"tide/internal/config"
)

// testConfig: three schedulers, short Raft timeouts so tests run fast.
func testConfig(ids ...string) config.Config {
	var cfg config.Config
	for _, id := range ids {
		cfg.Cluster.Schedulers = append(cfg.Cluster.Schedulers,
			config.SchedulerEntry{ID: id, HTTP: id + ":8100", Raft: id})
	}
	cfg.Scheduler.ApplyTimeoutMs = 1000
	cfg.Scheduler.Raft = config.Raft{
		HeartbeatTimeoutMs:   50,
		ElectionTimeoutMs:    50,
		LeaderLeaseTimeoutMs: 50,
		CommitTimeoutMs:      5,
	}
	return cfg
}

type cluster struct {
	stores     []*Store
	transports []*raft.InmemTransport
}

// newCluster starts s1, s2, s3 on in-memory transports and stores (§14).
func newCluster(t *testing.T) *cluster {
	t.Helper()
	ids := []string{"s1", "s2", "s3"}
	cfg := testConfig(ids...)
	c := &cluster{}
	for _, id := range ids {
		_, tr := raft.NewInmemTransport(raft.ServerAddress(id))
		c.transports = append(c.transports, tr)
	}
	for i := range c.transports {
		for j := range c.transports {
			if i != j {
				c.transports[i].Connect(raft.ServerAddress(ids[j]), c.transports[j])
			}
		}
	}
	for i, id := range ids {
		mem := raft.NewInmemStore()
		s, err := newStore(cfg, id, nil, backend{
			logs: mem, stable: mem, snaps: raft.NewInmemSnapshotStore(), transport: c.transports[i],
		})
		if err != nil {
			t.Fatal(err)
		}
		c.stores = append(c.stores, s)
	}
	t.Cleanup(func() {
		for _, s := range c.stores {
			if s != nil {
				s.Close()
			}
		}
	})
	return c
}

// leader waits until exactly one live store is leader and returns its index.
func (c *cluster) leader(t *testing.T) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		found, count := -1, 0
		for i, s := range c.stores {
			if s != nil && s.IsLeader() {
				found = i
				count++
			}
		}
		if count == 1 {
			return found
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("no single leader within 5s")
	return -1
}

// kill stops store i and cuts it off from the others.
func (c *cluster) kill(i int) {
	c.stores[i].Close()
	c.stores[i] = nil
	for j, tr := range c.transports {
		if j != i {
			tr.Disconnect(c.transports[i].LocalAddr())
		}
	}
}

func apply(t *testing.T, s *Store, cmd api.Command) api.ApplyResult {
	t.Helper()
	res, err := s.Apply(context.Background(), cmd)
	if err != nil {
		t.Fatalf("%s: %v", cmd.Type, err)
	}
	if !res.OK {
		t.Fatalf("%s rejected: %s", cmd.Type, res.Code)
	}
	return res
}

// place registers two nodes, creates two replicas and puts one ready replica on each node.
func place(t *testing.T, s *Store) {
	t.Helper()
	apply(t, s, api.Command{Type: api.CmdRegisterNode, RegisterNode: &api.RegisterNodeCmd{NodeID: "node-a", Addr: "a:1", Slots: 2}})
	apply(t, s, api.Command{Type: api.CmdRegisterNode, RegisterNode: &api.RegisterNodeCmd{NodeID: "node-b", Addr: "b:1", Slots: 2}})
	apply(t, s, api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: 2}})
	apply(t, s, api.Command{Type: api.CmdAssign, Assign: &api.AssignCmd{ReplicaID: "r-0001", NodeID: "node-a", Slot: 0}})
	apply(t, s, api.Command{Type: api.CmdAssign, Assign: &api.AssignCmd{ReplicaID: "r-0002", NodeID: "node-b", Slot: 0}})
	apply(t, s, api.Command{Type: api.CmdMarkReady, MarkReady: &api.MarkReadyCmd{ReplicaID: "r-0001", Generation: 1}})
	apply(t, s, api.Command{Type: api.CmdMarkReady, MarkReady: &api.MarkReadyCmd{ReplicaID: "r-0002", Generation: 1}})
}

func TestRaftElectsLeader(t *testing.T) {
	c := newCluster(t)
	l := c.leader(t)
	_, info := c.stores[l].LocalState()
	if info.Role != "leader" || info.LeaderID != c.stores[l].id || info.Term == 0 {
		t.Fatalf("bad leader info: %+v", info)
	}
	if info.LeaderHTTP != c.stores[l].id+":8100" {
		t.Fatalf("leader_http = %q", info.LeaderHTTP)
	}
	select {
	case v := <-c.stores[l].LeaderCh():
		if !v {
			t.Fatal("LeaderCh sent false to the new leader")
		}
	case <-time.After(time.Second):
		t.Fatal("LeaderCh sent nothing")
	}
	// followers agree on who leads
	for i, s := range c.stores {
		if i == l {
			continue
		}
		waitFor(t, func() bool { _, fi := s.LocalState(); return fi.LeaderID == info.LeaderID },
			"follower %d does not know the leader", i)
	}
}

func TestApplyOnFollowerNotLeader(t *testing.T) {
	c := newCluster(t)
	l := c.leader(t)
	f := c.stores[(l+1)%3]
	_, err := f.Apply(context.Background(), api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: 1}})
	if api.CodeOf(err) != api.ErrNotLeader {
		t.Fatalf("Apply on follower: %v", err)
	}
	if _, _, err := f.LinearizableRead(context.Background()); api.CodeOf(err) != api.ErrNotLeader {
		t.Fatalf("LinearizableRead on follower: %v", err)
	}
}

func TestRejectedCommandIsNotAnError(t *testing.T) {
	c := newCluster(t)
	s := c.stores[c.leader(t)]
	res, err := s.Apply(context.Background(), api.Command{Type: api.CmdAssign, Assign: &api.AssignCmd{ReplicaID: "r-0009"}})
	if err != nil || res.OK || res.Code != api.ErrUnknownReplica {
		t.Fatalf("got res=%+v err=%v", res, err)
	}
}

func TestStateReachesFollowers(t *testing.T) {
	c := newCluster(t)
	l := c.leader(t)
	place(t, c.stores[l])
	want, _ := c.stores[l].LocalState()
	for i, s := range c.stores {
		waitFor(t, func() bool { got, _ := s.LocalState(); return sameJSON(got, want) },
			"scheduler %d did not catch up", i)
	}
}

// M2 gate: kill the leader; a new one is elected and every binding is unchanged.
func TestLeaderFailoverKeepsBindings(t *testing.T) {
	c := newCluster(t)
	old := c.leader(t)
	place(t, c.stores[old])
	before, _, err := c.stores[old].LinearizableRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	c.kill(old)
	start := time.Now()
	l := c.leader(t)
	t.Logf("new leader %s elected in %s", c.stores[l].id, time.Since(start))

	after, _, err := c.stores[l].LinearizableRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for id, b := range before.Bindings {
		if after.Bindings[id] != b {
			t.Fatalf("binding %s changed: before %+v after %+v", id, b, after.Bindings[id])
		}
	}
	// the new leader can still write
	apply(t, c.stores[l], api.Command{Type: api.CmdMarkNodeLost, MarkNodeLost: &api.MarkNodeLostCmd{NodeID: "node-a"}})
}

// With two of three nodes stopped, the read fails within 2 s.
func TestLinearizableReadFailsWithoutQuorum(t *testing.T) {
	c := newCluster(t)
	l := c.leader(t)
	place(t, c.stores[l])
	c.kill((l + 1) % 3)
	c.kill((l + 2) % 3)

	start := time.Now()
	_, _, err := c.stores[l].LinearizableRead(context.Background())
	if code := api.CodeOf(err); code != api.ErrNoQuorum && code != api.ErrNotLeader {
		t.Fatalf("LinearizableRead without quorum: %v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("took %s, want under 2s", d)
	}
	_, err = c.stores[l].Apply(context.Background(), api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: 3}})
	if code := api.CodeOf(err); code != api.ErrNoQuorum && code != api.ErrNotLeader {
		t.Fatalf("Apply without quorum: %v", err)
	}
}

// A Raft snapshot taken on the leader restores to the same state.
func TestSnapshotRestoreRoundTrip(t *testing.T) {
	c := newCluster(t)
	s := c.stores[c.leader(t)]
	place(t, s)
	want, _ := s.LocalState()

	f := s.raft.Snapshot()
	if err := f.Error(); err != nil {
		t.Fatal(err)
	}
	_, rc, err := f.Open()
	if err != nil {
		t.Fatal(err)
	}
	g := newFSM()
	if err := g.Restore(rc); err != nil {
		t.Fatal(err)
	}
	got, applied := g.copyState()
	if !sameJSON(got, want) {
		t.Fatalf("restored state differs:\n got  %+v\n want %+v", got, want)
	}
	if _, wantApplied := s.fsm.copyState(); applied == 0 || applied != wantApplied {
		t.Fatalf("restored applied index = %d, want %d", applied, wantApplied)
	}
}

// New on real TCP and disk: one scheduler, write, close, reopen, state is still there.
func TestRestartFromDisk(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	l.Close()

	cfg := testConfig()
	cfg.Cluster.Schedulers = []config.SchedulerEntry{{ID: "s1", HTTP: "127.0.0.1:8101", Raft: addr}}
	cfg.Scheduler.DataDir = t.TempDir()

	s, err := New(cfg, "s1", nil)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, s.IsLeader, "single node never became leader")
	place(t, s)
	s.Close()

	s, err = New(cfg, "s1", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	waitFor(t, s.IsLeader, "single node never became leader after restart")
	st, info, err := s.LinearizableRead(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Bindings) != 2 || st.Replicas["r-0001"].Generation != 1 || info.AppliedIndex == 0 {
		t.Fatalf("state lost after restart: %+v %+v", st, info)
	}
}

func TestBadCommandBytes(t *testing.T) {
	res := newFSM().Apply(&raft.Log{Index: 1, Data: []byte("not json")})
	if r, ok := res.(api.ApplyResult); !ok || r.OK || r.Code != api.ErrBadRequest {
		t.Fatalf("got %+v", res)
	}
}

func sameJSON(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

func waitFor(t *testing.T, ok func() bool, format string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf(format, args...)
}
