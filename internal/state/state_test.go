package state

import (
	"encoding/json"
	"math/rand"
	"reflect"
	"strings"
	"testing"

	"tide/internal/api"
)

// fixture returns a valid state that exercises every status:
//
//	node-a alive, 2 slots: r-0002 assigned (gen 1) on slot 0
//	node-b alive, 2 slots: r-0003 ready    (gen 2) on slot 0
//	node-c lost,  2 slots: no bindings
//	r-0001 pending gen 0, r-0004 pending gen 3 (was placed and unassigned before)
func fixture() api.ClusterState {
	s := api.NewClusterState()
	s.Desired = 4
	s.Nodes["node-a"] = api.Node{NodeID: "node-a", Addr: "agent-a:8201", Slots: 2, Status: api.NodeAlive}
	s.Nodes["node-b"] = api.Node{NodeID: "node-b", Addr: "agent-b:8202", Slots: 2, Status: api.NodeAlive}
	s.Nodes["node-c"] = api.Node{NodeID: "node-c", Addr: "agent-c:8203", Slots: 2, Status: api.NodeLost}
	s.Replicas["r-0001"] = api.Replica{ReplicaID: "r-0001", Seq: 1, Generation: 0, Status: api.ReplicaPending}
	s.Replicas["r-0002"] = api.Replica{ReplicaID: "r-0002", Seq: 2, Generation: 1, Status: api.ReplicaAssigned}
	s.Replicas["r-0003"] = api.Replica{ReplicaID: "r-0003", Seq: 3, Generation: 2, Status: api.ReplicaReady}
	s.Replicas["r-0004"] = api.Replica{ReplicaID: "r-0004", Seq: 4, Generation: 3, Status: api.ReplicaPending}
	s.Bindings["r-0002"] = api.Binding{ReplicaID: "r-0002", NodeID: "node-a", Slot: 0, Generation: 1}
	s.Bindings["r-0003"] = api.Binding{ReplicaID: "r-0003", NodeID: "node-b", Slot: 0, Generation: 2}
	return s
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// Command constructors keep the table readable.
func regNode(id, addr string, slots int) api.Command {
	return api.Command{Type: api.CmdRegisterNode, RegisterNode: &api.RegisterNodeCmd{NodeID: id, Addr: addr, Slots: slots}}
}
func setDesired(n int) api.Command {
	return api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: n}}
}
func assign(r, node string, slot int, gen uint64) api.Command {
	return api.Command{Type: api.CmdAssign, Assign: &api.AssignCmd{ReplicaID: r, NodeID: node, Slot: slot, ExpectedGeneration: gen}}
}
func markReady(r string, gen uint64) api.Command {
	return api.Command{Type: api.CmdMarkReady, MarkReady: &api.MarkReadyCmd{ReplicaID: r, Generation: gen}}
}
func unassign(r string, gen uint64) api.Command {
	return api.Command{Type: api.CmdUnassign, Unassign: &api.UnassignCmd{ReplicaID: r, Generation: gen}}
}
func markLost(node string) api.Command {
	return api.Command{Type: api.CmdMarkNodeLost, MarkNodeLost: &api.MarkNodeLostCmd{NodeID: node}}
}

func TestFixtureIsValid(t *testing.T) {
	if v := CheckInvariants(fixture()); len(v) != 0 {
		t.Fatalf("fixture violates invariants: %v", v)
	}
}

// TestApply has one case per success path and per rejection code of the command
// table in section 6. Every rejection and every "OK, no change" case also asserts
// that the state is byte-for-byte unchanged.
func TestApply(t *testing.T) {
	type check func(t *testing.T, s api.ClusterState)

	cases := []struct {
		name      string
		setup     func(s *api.ClusterState) // optional tweak of the fixture
		cmd       api.Command
		want      api.ApplyResult
		unchanged bool
		check     check
	}{
		// ---------- malformed commands ----------
		{name: "nil payload", cmd: api.Command{Type: api.CmdAssign},
			want: reject(api.ErrBadRequest), unchanged: true},
		{name: "unknown type", cmd: api.Command{Type: "launch_rocket"},
			want: reject(api.ErrBadRequest), unchanged: true},

		// ---------- register_node ----------
		{name: "register_node empty id", cmd: regNode("", "x:1", 2),
			want: reject(api.ErrBadRequest), unchanged: true},
		{name: "register_node zero slots", cmd: regNode("node-d", "x:1", 0),
			want: reject(api.ErrBadRequest), unchanged: true},
		{name: "register_node new", cmd: regNode("node-d", "agent-d:8204", 3),
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				want := api.Node{NodeID: "node-d", Addr: "agent-d:8204", Slots: 3, Status: api.NodeAlive}
				if s.Nodes["node-d"] != want {
					t.Errorf("node-d = %+v, want %+v", s.Nodes["node-d"], want)
				}
			}},
		{name: "register_node revives lost node and updates addr and slots", cmd: regNode("node-c", "new-c:9", 4),
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				want := api.Node{NodeID: "node-c", Addr: "new-c:9", Slots: 4, Status: api.NodeAlive}
				if s.Nodes["node-c"] != want {
					t.Errorf("node-c = %+v, want %+v", s.Nodes["node-c"], want)
				}
			}},
		{name: "register_node keeps slots when node has bindings", cmd: regNode("node-a", "new-a:1", 1),
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				n := s.Nodes["node-a"]
				if n.Addr != "new-a:1" || n.Slots != 2 || n.Status != api.NodeAlive {
					t.Errorf("node-a = %+v, want addr new-a:1, slots 2, alive", n)
				}
			}},

		// ---------- set_desired ----------
		{name: "set_desired negative", cmd: setDesired(-1),
			want: reject(api.ErrBadRequest), unchanged: true},
		{name: "set_desired scale down", cmd: setDesired(3),
			want: reject(api.ErrScaleDownUnsupported), unchanged: true},
		{name: "set_desired equal is a no-op", cmd: setDesired(4),
			want: api.ApplyResult{OK: true, Created: []string{}}, unchanged: true},
		{name: "set_desired grows in seq order", cmd: setDesired(6),
			want: api.ApplyResult{OK: true, Created: []string{"r-0005", "r-0006"}},
			check: func(t *testing.T, s api.ClusterState) {
				if s.Desired != 6 {
					t.Errorf("desired = %d, want 6", s.Desired)
				}
				for seq, id := range map[int]string{5: "r-0005", 6: "r-0006"} {
					want := api.Replica{ReplicaID: id, Seq: seq, Generation: 0, Status: api.ReplicaPending}
					if s.Replicas[id] != want {
						t.Errorf("%s = %+v, want %+v", id, s.Replicas[id], want)
					}
				}
			}},
		{name: "set_desired from empty state", setup: func(s *api.ClusterState) { *s = api.NewClusterState() },
			cmd:  setDesired(2),
			want: api.ApplyResult{OK: true, Created: []string{"r-0001", "r-0002"}}},

		// ---------- assign (preconditions in table order) ----------
		{name: "assign unknown replica", cmd: assign("r-0099", "node-zz", 9, 7),
			want: reject(api.ErrUnknownReplica), unchanged: true},
		{name: "assign replica not pending", cmd: assign("r-0002", "node-zz", 9, 7),
			want: reject(api.ErrBadState), unchanged: true},
		{name: "assign stale expected generation", cmd: assign("r-0004", "node-zz", 9, 0),
			want: reject(api.ErrStaleGeneration), unchanged: true},
		{name: "assign unknown node", cmd: assign("r-0001", "node-zz", 9, 0),
			want: reject(api.ErrUnknownNode), unchanged: true},
		{name: "assign node not alive", cmd: assign("r-0001", "node-c", 9, 0),
			want: reject(api.ErrNodeNotAlive), unchanged: true},
		{name: "assign slot too high", cmd: assign("r-0001", "node-a", 2, 0),
			want: reject(api.ErrSlotOutOfRange), unchanged: true},
		{name: "assign slot negative", cmd: assign("r-0001", "node-a", -1, 0),
			want: reject(api.ErrSlotOutOfRange), unchanged: true},
		{name: "assign slot taken", cmd: assign("r-0001", "node-a", 0, 0),
			want: reject(api.ErrSlotTaken), unchanged: true},
		{name: "assign ok first placement", cmd: assign("r-0001", "node-a", 1, 0),
			want: api.ApplyResult{OK: true, Generation: 1},
			check: func(t *testing.T, s api.ClusterState) {
				wantR := api.Replica{ReplicaID: "r-0001", Seq: 1, Generation: 1, Status: api.ReplicaAssigned}
				wantB := api.Binding{ReplicaID: "r-0001", NodeID: "node-a", Slot: 1, Generation: 1}
				if s.Replicas["r-0001"] != wantR || s.Bindings["r-0001"] != wantB {
					t.Errorf("got %+v / %+v", s.Replicas["r-0001"], s.Bindings["r-0001"])
				}
			}},
		{name: "assign ok bumps an existing generation", cmd: assign("r-0004", "node-b", 1, 3),
			want: api.ApplyResult{OK: true, Generation: 4},
			check: func(t *testing.T, s api.ClusterState) {
				if g := s.Bindings["r-0004"].Generation; g != 4 {
					t.Errorf("binding generation = %d, want 4", g)
				}
			}},

		// ---------- mark_ready ----------
		{name: "mark_ready unknown replica", cmd: markReady("r-0099", 1),
			want: reject(api.ErrUnknownReplica), unchanged: true},
		{name: "mark_ready wrong generation", cmd: markReady("r-0002", 2),
			want: reject(api.ErrStaleGeneration), unchanged: true},
		{name: "mark_ready no binding", cmd: markReady("r-0004", 3),
			want: reject(api.ErrStaleGeneration), unchanged: true},
		{name: "mark_ready already ready is a no-op", cmd: markReady("r-0003", 2),
			want: api.ApplyResult{OK: true}, unchanged: true},
		{name: "mark_ready replica not assigned",
			setup: func(s *api.ClusterState) { // inconsistent on purpose: bound but pending
				r := s.Replicas["r-0002"]
				r.Status = api.ReplicaPending
				s.Replicas["r-0002"] = r
			},
			cmd: markReady("r-0002", 1), want: reject(api.ErrBadState), unchanged: true},
		{name: "mark_ready bound node not alive",
			setup: func(s *api.ClusterState) { // inconsistent on purpose: binding on a lost node
				n := s.Nodes["node-a"]
				n.Status = api.NodeLost
				s.Nodes["node-a"] = n
			},
			cmd: markReady("r-0002", 1), want: reject(api.ErrNodeNotAlive), unchanged: true},
		{name: "mark_ready ok", cmd: markReady("r-0002", 1),
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				if st := s.Replicas["r-0002"].Status; st != api.ReplicaReady {
					t.Errorf("status = %s, want ready", st)
				}
			}},

		// ---------- unassign ----------
		{name: "unassign unknown replica", cmd: unassign("r-0099", 1),
			want: reject(api.ErrUnknownReplica), unchanged: true},
		{name: "unassign wrong generation", cmd: unassign("r-0002", 0),
			want: reject(api.ErrStaleGeneration), unchanged: true},
		{name: "unassign no binding", cmd: unassign("r-0001", 0),
			want: reject(api.ErrStaleGeneration), unchanged: true},
		{name: "unassign ok from assigned", cmd: unassign("r-0002", 1),
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				want := api.Replica{ReplicaID: "r-0002", Seq: 2, Generation: 1, Status: api.ReplicaPending}
				if s.Replicas["r-0002"] != want {
					t.Errorf("r-0002 = %+v, want %+v", s.Replicas["r-0002"], want)
				}
				if _, ok := s.Bindings["r-0002"]; ok {
					t.Error("binding still present")
				}
			}},
		{name: "unassign ok from ready", cmd: unassign("r-0003", 2),
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				if r := s.Replicas["r-0003"]; r.Status != api.ReplicaPending || r.Generation != 2 {
					t.Errorf("r-0003 = %+v", r)
				}
			}},

		// ---------- mark_node_lost ----------
		{name: "mark_node_lost unknown node", cmd: markLost("node-zz"),
			want: reject(api.ErrUnknownNode), unchanged: true},
		{name: "mark_node_lost already lost is a no-op", cmd: markLost("node-c"),
			want: api.ApplyResult{OK: true}, unchanged: true},
		{name: "mark_node_lost ok releases its bindings only", cmd: markLost("node-a"),
			setup: func(s *api.ClusterState) { // add a second binding on node-a
				s.Replicas["r-0001"] = api.Replica{ReplicaID: "r-0001", Seq: 1, Generation: 1, Status: api.ReplicaReady}
				s.Bindings["r-0001"] = api.Binding{ReplicaID: "r-0001", NodeID: "node-a", Slot: 1, Generation: 1}
			},
			want: api.ApplyResult{OK: true},
			check: func(t *testing.T, s api.ClusterState) {
				if st := s.Nodes["node-a"].Status; st != api.NodeLost {
					t.Errorf("node-a status = %s, want lost", st)
				}
				for id, gen := range map[string]uint64{"r-0001": 1, "r-0002": 1} {
					if r := s.Replicas[id]; r.Status != api.ReplicaPending || r.Generation != gen {
						t.Errorf("%s = %+v, want pending gen %d", id, r, gen)
					}
					if _, ok := s.Bindings[id]; ok {
						t.Errorf("%s binding still present", id)
					}
				}
				if _, ok := s.Bindings["r-0003"]; !ok || s.Replicas["r-0003"].Status != api.ReplicaReady {
					t.Error("r-0003 on node-b must be untouched")
				}
			}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := fixture()
			if tc.setup != nil {
				tc.setup(&s)
			}
			before := mustJSON(t, s)

			got := Apply(&s, tc.cmd)

			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("result = %+v, want %+v", got, tc.want)
			}
			if tc.unchanged {
				if after := mustJSON(t, s); after != before {
					t.Fatalf("state changed:\n before %s\n after  %s", before, after)
				}
			}
			if tc.check != nil {
				tc.check(t, s)
			}
			// A command applied to a valid state must leave it valid. Cases whose
			// setup corrupts the state on purpose are skipped.
			if len(CheckInvariants(fixtureAfterSetup(tc.setup))) == 0 {
				if v := CheckInvariants(s); len(v) != 0 {
					t.Errorf("invariants violated after apply: %v", v)
				}
			}
		})
	}
}

func fixtureAfterSetup(setup func(*api.ClusterState)) api.ClusterState {
	s := fixture()
	if setup != nil {
		setup(&s)
	}
	return s
}

func TestApplyNilMaps(t *testing.T) {
	var s api.ClusterState // zero value, nil maps
	if got := Apply(&s, setDesired(1)); !got.OK {
		t.Fatalf("set_desired on zero state: %+v", got)
	}
	if got := Apply(&s, regNode("node-a", "a:1", 2)); !got.OK {
		t.Fatalf("register_node on zero state: %+v", got)
	}
}

// scenario is a realistic lifecycle: register, scale to 2 then 4, place, ready,
// lose a node, re-place, unassign after a failed dispatch.
func scenario() []api.Command {
	return []api.Command{
		regNode("node-a", "agent-a:8201", 2),
		regNode("node-b", "agent-b:8202", 2),
		setDesired(2),
		assign("r-0001", "node-a", 0, 0),
		assign("r-0002", "node-b", 0, 0),
		markReady("r-0001", 1),
		markReady("r-0002", 1),
		setDesired(4),
		assign("r-0003", "node-a", 1, 0),
		assign("r-0004", "node-b", 1, 0),
		markReady("r-0003", 1),
		markLost("node-a"),
		assign("r-0001", "node-b", 1, 1), // rejected: slot taken by r-0004
		unassign("r-0004", 1),
		assign("r-0001", "node-b", 1, 1),
		markReady("r-0001", 1), // stale: r-0001 is now generation 2
		markReady("r-0001", 2),
		regNode("node-a", "agent-a:8201", 2),
		assign("r-0003", "node-a", 0, 1),
		assign("r-0004", "node-a", 1, 1),
	}
}

func run(cmds []api.Command) (api.ClusterState, []api.ApplyResult) {
	s := api.NewClusterState()
	res := make([]api.ApplyResult, 0, len(cmds))
	for _, c := range cmds {
		res = append(res, Apply(&s, c))
	}
	return s, res
}

// TestApplyDeterministic: the same command sequence applied twice gives
// byte-identical JSON, for a fixed scenario and for many random sequences.
func TestApplyDeterministic(t *testing.T) {
	sequences := [][]api.Command{scenario()}
	for seed := int64(1); seed <= 50; seed++ {
		sequences = append(sequences, randomCommands(rand.New(rand.NewSource(seed)), 300))
	}
	for i, cmds := range sequences {
		s1, r1 := run(cmds)
		s2, r2 := run(cmds)
		if a, b := mustJSON(t, s1), mustJSON(t, s2); a != b {
			t.Fatalf("sequence %d: state differs:\n%s\n%s", i, a, b)
		}
		if a, b := mustJSON(t, r1), mustJSON(t, r2); a != b {
			t.Fatalf("sequence %d: results differ:\n%s\n%s", i, a, b)
		}
	}
}

func TestScenarioEndState(t *testing.T) {
	s, res := run(scenario())
	if v := CheckInvariants(s); len(v) != 0 {
		t.Fatalf("invariants: %v", v)
	}
	if res[12].Code != api.ErrSlotTaken {
		t.Errorf("step 12 = %+v, want slot_taken", res[12])
	}
	if res[15].Code != api.ErrStaleGeneration {
		t.Errorf("step 15 = %+v, want stale_generation", res[15])
	}
	want := map[string]api.Binding{
		"r-0001": {ReplicaID: "r-0001", NodeID: "node-b", Slot: 1, Generation: 2},
		"r-0002": {ReplicaID: "r-0002", NodeID: "node-b", Slot: 0, Generation: 1},
		"r-0003": {ReplicaID: "r-0003", NodeID: "node-a", Slot: 0, Generation: 2},
		"r-0004": {ReplicaID: "r-0004", NodeID: "node-a", Slot: 1, Generation: 2},
	}
	if !reflect.DeepEqual(s.Bindings, want) {
		t.Errorf("bindings = %+v\nwant %+v", s.Bindings, want)
	}
}

// TestApplyPreservesInvariants drives random command sequences from an empty state
// and checks every invariant after every command, plus the cross-snapshot rule that
// a replica's generation never decreases.
func TestApplyPreservesInvariants(t *testing.T) {
	for seed := int64(1); seed <= 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		s := api.NewClusterState()
		for step, c := range randomCommands(rng, 200) {
			prev := s.Clone()
			Apply(&s, c)
			if v := CheckInvariants(s); len(v) != 0 {
				t.Fatalf("seed %d step %d cmd %s: %v", seed, step, mustJSON(t, c), v)
			}
			for id, r := range prev.Replicas {
				if s.Replicas[id].Generation < r.Generation {
					t.Fatalf("seed %d step %d: %s generation went %d -> %d", seed, step, id, r.Generation, s.Replicas[id].Generation)
				}
			}
		}
	}
}

// randomCommands produces a mix of valid and invalid commands. Generations are drawn
// from a small range so that matching (accepted) and stale (rejected) values both occur.
func randomCommands(rng *rand.Rand, n int) []api.Command {
	nodes := []string{"node-a", "node-b", "node-c", "node-x"}
	replica := func() string { return api.ReplicaIDFor(1 + rng.Intn(6)) }
	gen := func() uint64 { return uint64(rng.Intn(4)) }
	cmds := make([]api.Command, 0, n)
	for i := 0; i < n; i++ {
		var c api.Command
		switch rng.Intn(7) {
		case 0:
			c = regNode(nodes[rng.Intn(3)], "addr-"+string(rune('a'+rng.Intn(3))), rng.Intn(4))
		case 1:
			c = setDesired(rng.Intn(8) - 1)
		case 2, 3:
			c = assign(replica(), nodes[rng.Intn(len(nodes))], rng.Intn(4)-1, gen())
		case 4:
			c = markReady(replica(), gen())
		case 5:
			c = unassign(replica(), gen())
		case 6:
			c = markLost(nodes[rng.Intn(len(nodes))])
		}
		cmds = append(cmds, c)
	}
	return cmds
}

func TestCheckInvariantsDetectsEach(t *testing.T) {
	cases := []struct {
		name    string
		corrupt func(s *api.ClusterState)
		prefix  string
	}{
		{"inv1 binding without replica", func(s *api.ClusterState) {
			s.Bindings["r-0099"] = api.Binding{ReplicaID: "r-0099", NodeID: "node-a", Slot: 1, Generation: 1}
		}, "inv1:"},
		{"inv1 generation mismatch", func(s *api.ClusterState) {
			b := s.Bindings["r-0002"]
			b.Generation = 7
			s.Bindings["r-0002"] = b
		}, "inv1:"},
		{"inv2 assigned without binding", func(s *api.ClusterState) {
			delete(s.Bindings, "r-0002")
		}, "inv2:"},
		{"inv2 pending with binding", func(s *api.ClusterState) {
			s.Bindings["r-0001"] = api.Binding{ReplicaID: "r-0001", NodeID: "node-a", Slot: 1, Generation: 0}
		}, "inv2:"},
		{"inv3 slot repeated", func(s *api.ClusterState) {
			s.Replicas["r-0001"] = api.Replica{ReplicaID: "r-0001", Seq: 1, Generation: 1, Status: api.ReplicaAssigned}
			s.Bindings["r-0001"] = api.Binding{ReplicaID: "r-0001", NodeID: "node-a", Slot: 0, Generation: 1}
		}, "inv3:"},
		{"inv3 slot out of range", func(s *api.ClusterState) {
			b := s.Bindings["r-0002"]
			b.Slot = 5
			s.Bindings["r-0002"] = b
		}, "inv3:"},
		{"inv3 more bindings than slots", func(s *api.ClusterState) {
			n := s.Nodes["node-a"]
			n.Slots = 0
			s.Nodes["node-a"] = n
		}, "inv3:"},
		{"inv4 binding on lost node", func(s *api.ClusterState) {
			n := s.Nodes["node-a"]
			n.Status = api.NodeLost
			s.Nodes["node-a"] = n
		}, "inv4:"},
		{"inv5 count differs from desired", func(s *api.ClusterState) {
			s.Desired = 5
		}, "inv5:"},
		{"inv5 id gap", func(s *api.ClusterState) {
			delete(s.Replicas, "r-0004")
			s.Replicas["r-0005"] = api.Replica{ReplicaID: "r-0005", Seq: 5, Status: api.ReplicaPending}
		}, "inv5:"},
		{"inv5 id does not match seq", func(s *api.ClusterState) {
			r := s.Replicas["r-0004"]
			r.Seq = 9
			s.Replicas["r-0004"] = r
		}, "inv5:"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := fixture()
			tc.corrupt(&s)
			v := CheckInvariants(s)
			found := false
			for _, m := range v {
				if strings.HasPrefix(m, tc.prefix) {
					found = true
				}
			}
			if !found {
				t.Fatalf("want a %q violation, got %v", tc.prefix, v)
			}
			// Same input, same output order.
			if again := CheckInvariants(s); !reflect.DeepEqual(v, again) {
				t.Fatalf("non-deterministic output: %v vs %v", v, again)
			}
		})
	}
}
