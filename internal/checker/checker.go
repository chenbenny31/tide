// Package checker records the E3 timeline and tests the safety rules (WS2, §12).
//
// Every 100 ms cmd/checker asks each scheduler for GET /v1/state and
// GET /v1/catalog and turns the answers into one Line (one JSON line in
// <run_id>.checker.jsonl). For each line it runs:
//
//   - state.CheckInvariants (inv1..inv5, §6) on that scheduler's state
//   - cross-snapshot checks (§6, checker only):
//     generation_decreased     a replica's generation went down on a scheduler
//     binding_changed          a binding committed before a leader change is
//     different after it, and its node is not lost
//     two_leaders_in_term      two schedulers claimed leadership in the same term
package checker

import (
	"fmt"
	"sort"

	"tide/internal/api"
	"tide/internal/state"
)

// CatalogReplica is one catalog entry as the checker records it.
type CatalogReplica struct {
	ReplicaID  string `json:"replica_id"`
	NodeID     string `json:"node_id"`
	Generation uint64 `json:"generation"`
}

// Line is one scheduler at one poll. It is written as one JSON line.
type Line struct {
	WallMs       int64            `json:"wall_ms"`   // bench host clock, unix ms
	Scheduler    string           `json:"scheduler"` // s1 | s2 | s3
	Up           bool             `json:"up"`        // GET /v1/state answered
	Role         string           `json:"role,omitempty"`
	Term         uint64           `json:"term,omitempty"`
	Leader       string           `json:"leader,omitempty"`
	AppliedIndex uint64           `json:"applied_index,omitempty"`
	Ready        []string         `json:"ready"`      // ready replica ids in this scheduler's state
	LostNodes    []string         `json:"lost_nodes"` // node ids with status lost
	CatalogOK    bool             `json:"catalog_ok"` // GET /v1/catalog returned 200 (leader only)
	Catalog      []CatalogReplica `json:"catalog"`
	Invariants   []string         `json:"invariants"` // state.CheckInvariants; empty = OK
	Cross        []string         `json:"cross"`      // cross-snapshot violations; empty = OK
}

// Violations is the number of broken rules on this line.
func (l Line) Violations() int { return len(l.Invariants) + len(l.Cross) }

// Checker keeps the history the cross-snapshot checks need.
// Use it from one goroutine.
type Checker struct {
	maxGen       map[string]map[string]uint64 // scheduler -> replica -> highest generation seen
	leaderOfTerm map[uint64]string            // term -> scheduler that said it was leader
	lastTerm     uint64                       // newest leader term seen
	lastBindings map[string]api.Binding       // bindings in the newest leader snapshot
}

func New() *Checker {
	return &Checker{
		maxGen:       map[string]map[string]uint64{},
		leaderOfTerm: map[uint64]string{},
	}
}

// Observe turns one scheduler's answers into a Line.
// st is nil if /v1/state failed; cat is nil if /v1/catalog failed.
func (c *Checker) Observe(wallMs int64, scheduler string, st *api.StateResponse, cat *api.CatalogResponse) Line {
	l := Line{
		WallMs: wallMs, Scheduler: scheduler,
		Ready: []string{}, LostNodes: []string{}, Catalog: []CatalogReplica{},
		Invariants: []string{}, Cross: []string{},
	}
	if cat != nil {
		l.CatalogOK = true
		for _, e := range cat.Replicas {
			l.Catalog = append(l.Catalog, CatalogReplica{e.ReplicaID, e.NodeID, e.Generation})
		}
	}
	if st == nil {
		// Down. Forget its generations: after a restart it may serve its
		// snapshot for a moment before replaying the log tail.
		delete(c.maxGen, scheduler)
		return l
	}
	l.Up = true
	l.Role, l.Term, l.Leader, l.AppliedIndex = st.Raft.Role, st.Raft.Term, st.Raft.LeaderID, st.Raft.AppliedIndex
	for _, id := range sortedKeys(st.State.Replicas) {
		if st.State.Replicas[id].Status == api.ReplicaReady {
			l.Ready = append(l.Ready, id)
		}
	}
	for _, id := range sortedKeys(st.State.Nodes) {
		if st.State.Nodes[id].Status == api.NodeLost {
			l.LostNodes = append(l.LostNodes, id)
		}
	}
	l.Invariants = append(l.Invariants, state.CheckInvariants(st.State)...)
	l.Cross = append(l.Cross, c.generations(scheduler, st.State)...)
	if st.Raft.Role == "leader" {
		l.Cross = append(l.Cross, c.leader(scheduler, st.Raft.Term, st.State)...)
	}
	return l
}

// A replica's generation never goes down on the same scheduler.
func (c *Checker) generations(scheduler string, st api.ClusterState) []string {
	seen := c.maxGen[scheduler]
	if seen == nil {
		seen = map[string]uint64{}
		c.maxGen[scheduler] = seen
	}
	var out []string
	for _, id := range sortedKeys(st.Replicas) {
		gen := st.Replicas[id].Generation
		if gen < seen[id] {
			out = append(out, fmt.Sprintf("generation_decreased: %s went from %d to %d", id, seen[id], gen))
			continue
		}
		seen[id] = gen
	}
	return out
}

// One leader per term, and bindings survive a leader change unless their node is lost.
func (c *Checker) leader(scheduler string, term uint64, st api.ClusterState) []string {
	var out []string
	if prev, ok := c.leaderOfTerm[term]; ok && prev != scheduler {
		out = append(out, fmt.Sprintf("two_leaders_in_term: term %d had leader %s, now %s", term, prev, scheduler))
	}
	c.leaderOfTerm[term] = scheduler
	if term < c.lastTerm {
		return out // an old leader that has not noticed yet; nothing to compare
	}
	if term > c.lastTerm && c.lastBindings != nil {
		for _, id := range sortedKeys(c.lastBindings) {
			old := c.lastBindings[id]
			if st.Nodes[old.NodeID].Status == api.NodeLost {
				continue // allowed: the node was declared lost
			}
			if now, ok := st.Bindings[id]; !ok || now != old {
				out = append(out, fmt.Sprintf("binding_changed: %s was %s/%d gen %d in term %d, now %+v in term %d",
					id, old.NodeID, old.Slot, old.Generation, c.lastTerm, now, term))
			}
		}
	}
	c.lastTerm = term
	c.lastBindings = st.Bindings
	return out
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
