package state

import (
	"fmt"

	"tide/internal/api"
)

// CheckInvariants returns one message per violated invariant; empty means OK.
// Messages are prefixed "inv<N>:" with N from section 6 and are produced in a
// deterministic order, so the checker can compare them across schedulers.
//
//  1. Every binding's replica exists, and binding generation = replica generation.
//  2. A replica is assigned or ready iff it has a binding; pending replicas have none.
//  3. On each node, bindings <= slots, every slot index is in range, no slot repeats.
//  4. No binding points at a lost node.
//  5. Replica count = Desired, with ids r-0001 ... in seq order.
func CheckInvariants(s api.ClusterState) []string {
	var out []string
	add := func(format string, args ...any) { out = append(out, fmt.Sprintf(format, args...)) }

	bindingIDs := sortedKeys(s.Bindings)
	replicaIDs := sortedKeys(s.Replicas)

	// 1. Binding -> replica consistency.
	for _, id := range bindingIDs {
		b := s.Bindings[id]
		if b.ReplicaID != id {
			add("inv1: binding key %s holds replica_id %q", id, b.ReplicaID)
		}
		r, exists := s.Replicas[id]
		if !exists {
			add("inv1: binding %s has no replica", id)
			continue
		}
		if b.Generation != r.Generation {
			add("inv1: binding %s generation %d != replica generation %d", id, b.Generation, r.Generation)
		}
	}

	// 2. Status <-> binding.
	for _, id := range replicaIDs {
		r := s.Replicas[id]
		_, bound := s.Bindings[id]
		switch r.Status {
		case api.ReplicaAssigned, api.ReplicaReady:
			if !bound {
				add("inv2: replica %s is %s but has no binding", id, r.Status)
			}
		case api.ReplicaPending:
			if bound {
				add("inv2: replica %s is pending but has a binding", id)
			}
		default:
			add("inv2: replica %s has unknown status %q", id, r.Status)
		}
	}

	// 3. Per-node slot accounting. 4. No binding on a lost (or unknown) node.
	perNode := map[string][]api.Binding{}
	for _, id := range bindingIDs {
		b := s.Bindings[id]
		perNode[b.NodeID] = append(perNode[b.NodeID], b)
	}
	for _, nodeID := range sortedKeys(perNode) {
		bs := perNode[nodeID]
		n, exists := s.Nodes[nodeID]
		if !exists {
			// SPEC-GAP(§6): a binding on a node that does not exist is not named by
			// any invariant; it is reported under 4 as the closest rule.
			add("inv4: %d binding(s) point at unknown node %s", len(bs), nodeID)
			continue
		}
		if len(bs) > n.Slots {
			add("inv3: node %s has %d bindings for %d slots", nodeID, len(bs), n.Slots)
		}
		seen := map[int]string{}
		for _, b := range bs {
			if b.Slot < 0 || b.Slot >= n.Slots {
				add("inv3: binding %s uses slot %d outside [0,%d) on node %s", b.ReplicaID, b.Slot, n.Slots, nodeID)
			}
			if other, dup := seen[b.Slot]; dup {
				add("inv3: node %s slot %d used by both %s and %s", nodeID, b.Slot, other, b.ReplicaID)
			} else {
				seen[b.Slot] = b.ReplicaID
			}
		}
		if n.Status == api.NodeLost {
			for _, b := range bs {
				add("inv4: binding %s points at lost node %s", b.ReplicaID, nodeID)
			}
		}
	}

	// 5. Replica set = r-0001 .. r-<Desired>.
	if len(s.Replicas) != s.Desired {
		add("inv5: %d replicas but desired %d", len(s.Replicas), s.Desired)
	}
	for _, id := range replicaIDs {
		r := s.Replicas[id]
		if r.ReplicaID != id {
			add("inv5: replica key %s holds replica_id %q", id, r.ReplicaID)
		}
		if want := api.ReplicaIDFor(r.Seq); want != id {
			add("inv5: replica %s has seq %d (expected id %s)", id, r.Seq, want)
		}
		if r.Seq < 1 || r.Seq > len(s.Replicas) {
			add("inv5: replica %s seq %d outside 1..%d", id, r.Seq, len(s.Replicas))
		}
	}
	return out
}
