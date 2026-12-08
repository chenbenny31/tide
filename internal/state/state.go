// Package state is TIDE's replicated placement state machine (design doc v1.0, section 6).
//
// Apply is pure and deterministic: no clock, no randomness, no I/O, and no result
// that depends on map iteration order. Every scheduler applies the same Raft log
// through this function and must end up with byte-identical state.
package state

import (
	"sort"

	"tide/internal/api"
)

// Apply mutates s in place and returns the result. Preconditions are checked in the
// order given by the command table in section 6; the first failing one returns
// OK=false with its code and leaves s unchanged.
func Apply(s *api.ClusterState, cmd api.Command) api.ApplyResult {
	ensureMaps(s)
	switch cmd.Type {
	case api.CmdRegisterNode:
		if cmd.RegisterNode == nil {
			return reject(api.ErrBadRequest)
		}
		return applyRegisterNode(s, *cmd.RegisterNode)
	case api.CmdSetDesired:
		if cmd.SetDesired == nil {
			return reject(api.ErrBadRequest)
		}
		return applySetDesired(s, *cmd.SetDesired)
	case api.CmdAssign:
		if cmd.Assign == nil {
			return reject(api.ErrBadRequest)
		}
		return applyAssign(s, *cmd.Assign)
	case api.CmdMarkReady:
		if cmd.MarkReady == nil {
			return reject(api.ErrBadRequest)
		}
		return applyMarkReady(s, *cmd.MarkReady)
	case api.CmdUnassign:
		if cmd.Unassign == nil {
			return reject(api.ErrBadRequest)
		}
		return applyUnassign(s, *cmd.Unassign)
	case api.CmdMarkNodeLost:
		if cmd.MarkNodeLost == nil {
			return reject(api.ErrBadRequest)
		}
		return applyMarkNodeLost(s, *cmd.MarkNodeLost)
	default:
		// SPEC-GAP(§6): unknown command types are not listed; rejecting with
		// bad_request is the conservative choice (state unchanged).
		return reject(api.ErrBadRequest)
	}
}

func ok() api.ApplyResult { return api.ApplyResult{OK: true} }

func reject(code api.ErrorCode) api.ApplyResult {
	return api.ApplyResult{OK: false, Code: code}
}

func ensureMaps(s *api.ClusterState) {
	if s.Nodes == nil {
		s.Nodes = map[string]api.Node{}
	}
	if s.Replicas == nil {
		s.Replicas = map[string]api.Replica{}
	}
	if s.Bindings == nil {
		s.Bindings = map[string]api.Binding{}
	}
}

// register_node: node_id non-empty and slots >= 1 -> bad_request.
// New node: add as alive. Existing node: set alive, update addr; update slots only
// if the node has no bindings.
func applyRegisterNode(s *api.ClusterState, c api.RegisterNodeCmd) api.ApplyResult {
	if c.NodeID == "" || c.Slots < 1 {
		return reject(api.ErrBadRequest)
	}
	n, exists := s.Nodes[c.NodeID]
	if !exists {
		s.Nodes[c.NodeID] = api.Node{
			NodeID: c.NodeID,
			Addr:   c.Addr,
			Slots:  c.Slots,
			Status: api.NodeAlive,
		}
		return ok()
	}
	n.Status = api.NodeAlive
	n.Addr = c.Addr
	if countBindingsOn(s, c.NodeID) == 0 {
		n.Slots = c.Slots
	}
	s.Nodes[c.NodeID] = n
	return ok()
}

// set_desired: replicas >= 0 -> bad_request; replicas >= current count ->
// scale_down_unsupported. Creates replicas count+1..replicas as pending, gen 0.
func applySetDesired(s *api.ClusterState, c api.SetDesiredCmd) api.ApplyResult {
	if c.Replicas < 0 {
		return reject(api.ErrBadRequest)
	}
	count := len(s.Replicas)
	if c.Replicas < count {
		return reject(api.ErrScaleDownUnsupported)
	}
	created := make([]string, 0, c.Replicas-count)
	for seq := count + 1; seq <= c.Replicas; seq++ {
		id := api.ReplicaIDFor(seq)
		s.Replicas[id] = api.Replica{
			ReplicaID:  id,
			Seq:        seq,
			Generation: 0,
			Status:     api.ReplicaPending,
		}
		created = append(created, id)
	}
	s.Desired = c.Replicas
	return api.ApplyResult{OK: true, Created: created}
}

// assign: see the section 6 table for the precondition order.
func applyAssign(s *api.ClusterState, c api.AssignCmd) api.ApplyResult {
	r, exists := s.Replicas[c.ReplicaID]
	if !exists {
		return reject(api.ErrUnknownReplica)
	}
	if r.Status != api.ReplicaPending {
		return reject(api.ErrBadState)
	}
	if c.ExpectedGeneration != r.Generation {
		return reject(api.ErrStaleGeneration)
	}
	n, exists := s.Nodes[c.NodeID]
	if !exists {
		return reject(api.ErrUnknownNode)
	}
	if n.Status != api.NodeAlive {
		return reject(api.ErrNodeNotAlive)
	}
	if c.Slot < 0 || c.Slot >= n.Slots {
		return reject(api.ErrSlotOutOfRange)
	}
	for _, b := range s.Bindings {
		if b.NodeID == c.NodeID && b.Slot == c.Slot {
			return reject(api.ErrSlotTaken)
		}
	}
	r.Generation++
	r.Status = api.ReplicaAssigned
	s.Replicas[r.ReplicaID] = r
	s.Bindings[r.ReplicaID] = api.Binding{
		ReplicaID:  r.ReplicaID,
		NodeID:     c.NodeID,
		Slot:       c.Slot,
		Generation: r.Generation,
	}
	return api.ApplyResult{OK: true, Generation: r.Generation}
}

// mark_ready: replica exists -> unknown_replica; a binding with this generation ->
// stale_generation; already ready -> OK no-op; replica assigned -> bad_state;
// bound node alive -> node_not_alive.
func applyMarkReady(s *api.ClusterState, c api.MarkReadyCmd) api.ApplyResult {
	r, exists := s.Replicas[c.ReplicaID]
	if !exists {
		return reject(api.ErrUnknownReplica)
	}
	b, bound := s.Bindings[c.ReplicaID]
	if !bound || b.Generation != c.Generation {
		return reject(api.ErrStaleGeneration)
	}
	if r.Status == api.ReplicaReady {
		return ok()
	}
	if r.Status != api.ReplicaAssigned {
		return reject(api.ErrBadState)
	}
	if n, exists := s.Nodes[b.NodeID]; !exists || n.Status != api.NodeAlive {
		return reject(api.ErrNodeNotAlive)
	}
	r.Status = api.ReplicaReady
	s.Replicas[r.ReplicaID] = r
	return ok()
}

// unassign: replica exists -> unknown_replica; a binding with this generation ->
// stale_generation. Deletes the binding; replica becomes pending; gen unchanged.
func applyUnassign(s *api.ClusterState, c api.UnassignCmd) api.ApplyResult {
	r, exists := s.Replicas[c.ReplicaID]
	if !exists {
		return reject(api.ErrUnknownReplica)
	}
	b, bound := s.Bindings[c.ReplicaID]
	if !bound || b.Generation != c.Generation {
		return reject(api.ErrStaleGeneration)
	}
	delete(s.Bindings, c.ReplicaID)
	r.Status = api.ReplicaPending
	s.Replicas[r.ReplicaID] = r
	return ok()
}

// mark_node_lost: node exists -> unknown_node; already lost -> OK no-op.
// Node becomes lost; every binding on it is deleted and its replica becomes
// pending (generation unchanged).
func applyMarkNodeLost(s *api.ClusterState, c api.MarkNodeLostCmd) api.ApplyResult {
	n, exists := s.Nodes[c.NodeID]
	if !exists {
		return reject(api.ErrUnknownNode)
	}
	if n.Status == api.NodeLost {
		return ok()
	}
	n.Status = api.NodeLost
	s.Nodes[c.NodeID] = n
	for _, id := range sortedKeys(s.Bindings) {
		b := s.Bindings[id]
		if b.NodeID != c.NodeID {
			continue
		}
		delete(s.Bindings, id)
		if r, exists := s.Replicas[id]; exists {
			r.Status = api.ReplicaPending
			s.Replicas[id] = r
		}
	}
	return ok()
}

func countBindingsOn(s *api.ClusterState, nodeID string) int {
	n := 0
	for _, b := range s.Bindings {
		if b.NodeID == nodeID {
			n++
		}
	}
	return n
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
