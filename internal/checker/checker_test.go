package checker

import (
	"bufio"
	"encoding/json"
	"os"
	"testing"

	"tide/internal/api"
)

// goodState: two nodes, r-0001 on node-a and r-0002 on node-b, both ready.
func goodState() api.ClusterState {
	st := api.NewClusterState()
	st.Desired = 2
	st.Nodes["node-a"] = api.Node{NodeID: "node-a", Slots: 2, Status: api.NodeAlive}
	st.Nodes["node-b"] = api.Node{NodeID: "node-b", Slots: 2, Status: api.NodeAlive}
	st.Replicas["r-0001"] = api.Replica{ReplicaID: "r-0001", Seq: 1, Generation: 1, Status: api.ReplicaReady}
	st.Replicas["r-0002"] = api.Replica{ReplicaID: "r-0002", Seq: 2, Generation: 1, Status: api.ReplicaReady}
	st.Bindings["r-0001"] = api.Binding{ReplicaID: "r-0001", NodeID: "node-a", Slot: 0, Generation: 1}
	st.Bindings["r-0002"] = api.Binding{ReplicaID: "r-0002", NodeID: "node-b", Slot: 0, Generation: 1}
	return st
}

func resp(id, role string, term uint64, st api.ClusterState) *api.StateResponse {
	return &api.StateResponse{Raft: api.RaftInfo{SchedulerID: id, Role: role, Term: term, LeaderID: "s1"}, State: st}
}

func TestGoodStateHasNoViolations(t *testing.T) {
	c := New()
	cat := &api.CatalogResponse{Replicas: []api.CatalogEntry{{ReplicaID: "r-0001", NodeID: "node-a", Generation: 1}}}
	l := c.Observe(1, "s1", resp("s1", "leader", 2, goodState()), cat)
	if l.Violations() != 0 || !l.Up || !l.CatalogOK || len(l.Ready) != 2 || len(l.Catalog) != 1 {
		t.Fatalf("line: %+v", l)
	}
	down := c.Observe(1, "s3", nil, nil)
	if down.Up || down.CatalogOK || down.Violations() != 0 {
		t.Fatalf("down line: %+v", down)
	}
}

func TestInvariantsAreReported(t *testing.T) {
	st := goodState()
	st.Nodes["node-a"] = api.Node{NodeID: "node-a", Slots: 2, Status: api.NodeLost} // inv4
	l := New().Observe(1, "s1", resp("s1", "follower", 2, st), nil)
	if len(l.Invariants) == 0 || len(l.LostNodes) != 1 {
		t.Fatalf("line: %+v", l)
	}
}

func TestGenerationDecreased(t *testing.T) {
	c := New()
	c.Observe(1, "s2", resp("s2", "follower", 2, goodState()), nil)
	st := goodState()
	r := st.Replicas["r-0001"]
	r.Generation, r.Status = 0, api.ReplicaPending
	st.Replicas["r-0001"] = r
	delete(st.Bindings, "r-0001")
	if l := c.Observe(2, "s2", resp("s2", "follower", 2, st), nil); len(l.Cross) != 1 {
		t.Fatalf("cross: %v", l.Cross)
	}
}

func TestBindingChangedAcrossLeaderChange(t *testing.T) {
	c := New()
	c.Observe(1, "s1", resp("s1", "leader", 2, goodState()), nil)

	// new leader in term 3 has r-0002 on another slot: not allowed
	st := goodState()
	st.Bindings["r-0002"] = api.Binding{ReplicaID: "r-0002", NodeID: "node-b", Slot: 1, Generation: 1}
	if l := c.Observe(2, "s2", resp("s2", "leader", 3, st), nil); len(l.Cross) != 1 {
		t.Fatalf("cross: %v", l.Cross)
	}
}

func TestBindingMayMoveIfNodeLost(t *testing.T) {
	c := New()
	c.Observe(1, "s1", resp("s1", "leader", 2, goodState()), nil)

	st := goodState()
	st.Nodes["node-a"] = api.Node{NodeID: "node-a", Slots: 2, Status: api.NodeLost}
	r := st.Replicas["r-0001"]
	r.Status = api.ReplicaPending
	st.Replicas["r-0001"] = r
	delete(st.Bindings, "r-0001")
	if l := c.Observe(2, "s2", resp("s2", "leader", 3, st), nil); l.Violations() != 0 {
		t.Fatalf("violations: %v %v", l.Invariants, l.Cross)
	}
}

func TestTwoLeadersInTerm(t *testing.T) {
	c := New()
	c.Observe(1, "s1", resp("s1", "leader", 4, goodState()), nil)
	if l := c.Observe(1, "s2", resp("s2", "leader", 4, goodState()), nil); len(l.Cross) != 1 {
		t.Fatalf("cross: %v", l.Cross)
	}
}

// Recorded timelines with known answers (testdata/*.jsonl).

func TestRecoveryLeaderKill(t *testing.T) {
	r := Analyze(readLines(t, "testdata/leader_kill.checker.jsonl"),
		Event{Event: "kill", Kind: "leader", Target: "s1", WallTs: 1000}, 2)
	if r.CatalogRecoveryS == nil || *r.CatalogRecoveryS != 1.6 {
		t.Fatalf("catalog recovery = %v, want 1.6", deref(r.CatalogRecoveryS))
	}
	if r.Violations != 0 || r.GapS != nil {
		t.Fatalf("recovery: %+v", r)
	}
}

// The killed leader answers one more poll after wall_ts; that must not count.
func TestRecoveryLeaderKillOldLeaderAnswersLate(t *testing.T) {
	r := Analyze(readLines(t, "testdata/leader_kill_late.checker.jsonl"),
		Event{Event: "kill", Kind: "leader", Target: "s1", WallTs: 10000}, 2)
	if r.CatalogRecoveryS == nil || *r.CatalogRecoveryS != 2.4 {
		t.Fatalf("catalog recovery = %v, want 2.4", deref(r.CatalogRecoveryS))
	}
}

// After a scheduler was down, a lower generation is not a violation (it may
// serve its snapshot before replaying the log tail).
func TestGenerationResetAfterDown(t *testing.T) {
	c := New()
	c.Observe(1, "s2", resp("s2", "follower", 2, goodState()), nil)
	c.Observe(2, "s2", nil, nil) // killed
	st := goodState()
	r := st.Replicas["r-0001"]
	r.Generation, r.Status = 0, api.ReplicaPending
	st.Replicas["r-0001"] = r
	delete(st.Bindings, "r-0001")
	if l := c.Observe(3, "s2", resp("s2", "follower", 2, st), nil); len(l.Cross) != 0 {
		t.Fatalf("cross: %v", l.Cross)
	}
}

func TestRecoveryAgentKill(t *testing.T) {
	r := Analyze(readLines(t, "testdata/agent_kill.checker.jsonl"),
		Event{Event: "kill", Kind: "agent", Target: "node-a", WallTs: 1000}, 2)
	if r.GapS == nil || *r.GapS != 6.0 {
		t.Fatalf("gap = %v, want 6.0", deref(r.GapS))
	}
	if r.ReplicaRecoveryS == nil || *r.ReplicaRecoveryS != 8.0 {
		t.Fatalf("replica recovery = %v, want 8.0", deref(r.ReplicaRecoveryS))
	}
	if r.Violations != 0 || r.CatalogRecoveryS != nil {
		t.Fatalf("recovery: %+v", r)
	}
}

func readLines(t *testing.T, path string) []Line {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []Line
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		var l Line
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		out = append(out, l)
	}
	return out
}

func deref(p *float64) any {
	if p == nil {
		return nil
	}
	return *p
}
