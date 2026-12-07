// Package testutil holds WS1 test fakes. FakeStore stands in for WS2's memstore
// until it is merged; it applies commands by the rules in design doc §6.
package testutil

import (
	"context"
	"sort"
	"sync"

	"tide/internal/api"
)

// FakeStore implements api.Store in memory. It starts as leader.
type FakeStore struct {
	mu       sync.Mutex
	state    api.ClusterState
	info     api.RaftInfo
	leaderCh chan bool
	log      []api.Command // every command this store accepted, in order
}

func NewFakeStore(id, httpAddr string) *FakeStore {
	s := &FakeStore{
		state:    api.NewClusterState(),
		leaderCh: make(chan bool, 16),
		info: api.RaftInfo{
			SchedulerID: id,
			Role:        "leader",
			Term:        1,
			LeaderID:    id,
			LeaderHTTP:  httpAddr,
		},
	}
	s.leaderCh <- true
	return s
}

// SetLeader flips leadership. leaderID and leaderHTTP describe the new leader
// as this node sees it ("" when unknown).
func (s *FakeStore) SetLeader(isLeader bool, leaderID, leaderHTTP string) {
	s.mu.Lock()
	was := s.info.Role == "leader"
	s.info.Term++
	s.info.LeaderID = leaderID
	s.info.LeaderHTTP = leaderHTTP
	if isLeader {
		s.info.Role = "leader"
	} else {
		s.info.Role = "follower"
	}
	s.mu.Unlock()
	if was != isLeader {
		s.leaderCh <- isLeader
	}
}

// Commands returns a copy of every command applied so far.
func (s *FakeStore) Commands() []api.Command {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]api.Command(nil), s.log...)
}

func (s *FakeStore) Apply(ctx context.Context, cmd api.Command) (api.ApplyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.info.Role != "leader" {
		return api.ApplyResult{}, api.Errf(api.ErrNotLeader, "not leader")
	}
	res := ApplyRules(&s.state, cmd)
	s.log = append(s.log, cmd)
	s.info.CommitIndex++
	s.info.AppliedIndex++
	return res, nil
}

func (s *FakeStore) LinearizableRead(ctx context.Context) (api.ClusterState, api.RaftInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.info.Role != "leader" {
		return api.ClusterState{}, api.RaftInfo{}, api.Errf(api.ErrNotLeader, "not leader")
	}
	return s.state.Clone(), s.info, nil
}

func (s *FakeStore) LocalState() (api.ClusterState, api.RaftInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.state.Clone(), s.info
}

func (s *FakeStore) IsLeader() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.info.Role == "leader"
}

func (s *FakeStore) LeaderCh() <-chan bool { return s.leaderCh }
func (s *FakeStore) Close() error          { return nil }

// ApplyRules follows the command table in §6: preconditions top to bottom,
// first failure wins and changes nothing.
func ApplyRules(s *api.ClusterState, cmd api.Command) api.ApplyResult {
	reject := func(code api.ErrorCode) api.ApplyResult { return api.ApplyResult{OK: false, Code: code} }
	switch cmd.Type {

	case api.CmdRegisterNode:
		c := cmd.RegisterNode
		if c == nil || c.NodeID == "" || c.Slots < 1 {
			return reject(api.ErrBadRequest)
		}
		n, ok := s.Nodes[c.NodeID]
		if !ok {
			s.Nodes[c.NodeID] = api.Node{NodeID: c.NodeID, Addr: c.Addr, Slots: c.Slots, Status: api.NodeAlive}
			return api.ApplyResult{OK: true}
		}
		n.Status = api.NodeAlive
		n.Addr = c.Addr
		if bindingsOn(*s, c.NodeID) == 0 {
			n.Slots = c.Slots
		}
		s.Nodes[c.NodeID] = n
		return api.ApplyResult{OK: true}

	case api.CmdSetDesired:
		c := cmd.SetDesired
		if c == nil || c.Replicas < 0 {
			return reject(api.ErrBadRequest)
		}
		if c.Replicas < len(s.Replicas) {
			return reject(api.ErrScaleDownUnsupported)
		}
		created := []string{}
		for seq := len(s.Replicas) + 1; seq <= c.Replicas; seq++ {
			id := api.ReplicaIDFor(seq)
			s.Replicas[id] = api.Replica{ReplicaID: id, Seq: seq, Status: api.ReplicaPending}
			created = append(created, id)
		}
		s.Desired = c.Replicas
		return api.ApplyResult{OK: true, Created: created}

	case api.CmdAssign:
		c := cmd.Assign
		if c == nil {
			return reject(api.ErrBadRequest)
		}
		r, ok := s.Replicas[c.ReplicaID]
		if !ok {
			return reject(api.ErrUnknownReplica)
		}
		if r.Status != api.ReplicaPending {
			return reject(api.ErrBadState)
		}
		if c.ExpectedGeneration != r.Generation {
			return reject(api.ErrStaleGeneration)
		}
		n, ok := s.Nodes[c.NodeID]
		if !ok {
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
			ReplicaID: r.ReplicaID, NodeID: c.NodeID, Slot: c.Slot, Generation: r.Generation,
		}
		return api.ApplyResult{OK: true, Generation: r.Generation}

	case api.CmdMarkReady:
		c := cmd.MarkReady
		if c == nil {
			return reject(api.ErrBadRequest)
		}
		r, ok := s.Replicas[c.ReplicaID]
		if !ok {
			return reject(api.ErrUnknownReplica)
		}
		b, ok := s.Bindings[c.ReplicaID]
		if !ok || b.Generation != c.Generation {
			return reject(api.ErrStaleGeneration)
		}
		if r.Status == api.ReplicaReady {
			return api.ApplyResult{OK: true}
		}
		if r.Status != api.ReplicaAssigned {
			return reject(api.ErrBadState)
		}
		if s.Nodes[b.NodeID].Status != api.NodeAlive {
			return reject(api.ErrNodeNotAlive)
		}
		r.Status = api.ReplicaReady
		s.Replicas[r.ReplicaID] = r
		return api.ApplyResult{OK: true}

	case api.CmdUnassign:
		c := cmd.Unassign
		if c == nil {
			return reject(api.ErrBadRequest)
		}
		r, ok := s.Replicas[c.ReplicaID]
		if !ok {
			return reject(api.ErrUnknownReplica)
		}
		b, ok := s.Bindings[c.ReplicaID]
		if !ok || b.Generation != c.Generation {
			return reject(api.ErrStaleGeneration)
		}
		delete(s.Bindings, c.ReplicaID)
		r.Status = api.ReplicaPending
		s.Replicas[r.ReplicaID] = r
		return api.ApplyResult{OK: true}

	case api.CmdMarkNodeLost:
		c := cmd.MarkNodeLost
		if c == nil {
			return reject(api.ErrBadRequest)
		}
		n, ok := s.Nodes[c.NodeID]
		if !ok {
			return reject(api.ErrUnknownNode)
		}
		if n.Status == api.NodeLost {
			return api.ApplyResult{OK: true}
		}
		n.Status = api.NodeLost
		s.Nodes[c.NodeID] = n
		ids := []string{}
		for id, b := range s.Bindings {
			if b.NodeID == c.NodeID {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids)
		for _, id := range ids {
			delete(s.Bindings, id)
			r := s.Replicas[id]
			r.Status = api.ReplicaPending
			s.Replicas[id] = r
		}
		return api.ApplyResult{OK: true}
	}
	return reject(api.ErrBadRequest)
}

func bindingsOn(s api.ClusterState, nodeID string) int {
	count := 0
	for _, b := range s.Bindings {
		if b.NodeID == nodeID {
			count++
		}
	}
	return count
}
