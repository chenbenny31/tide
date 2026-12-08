// Package memstore implements api.Store without Raft (design doc v1.0, section 6),
// for other workstreams' tests and early development. Commands go straight through
// state.Apply under a mutex; there is one node and it starts as leader.
package memstore

import (
	"context"
	"sync"

	"tide/internal/api"
	"tide/internal/state"
)

// SchedulerID is the id reported in RaftInfo.
const SchedulerID = "mem"

// Store is an in-memory api.Store. It is safe for concurrent use.
type Store struct {
	mu       sync.RWMutex
	st       api.ClusterState
	leader   bool
	closed   bool
	term     uint64
	applied  uint64
	leaderCh chan bool
}

var _ api.Store = (*Store)(nil)

// New returns a store that is already leader (term 1) and has sent true on LeaderCh.
func New() *Store {
	s := &Store{
		st:       api.NewClusterState(),
		leader:   true,
		term:     1,
		leaderCh: make(chan bool, 16),
	}
	s.leaderCh <- true
	return s
}

// SetLeader simulates gaining or losing leadership. While not leader, Apply and
// LinearizableRead return not_leader. Each change is sent on LeaderCh; becoming
// leader again starts a new term.
func (s *Store) SetLeader(leader bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.leader == leader {
		return
	}
	s.leader = leader
	if leader {
		s.term++
	}
	s.notify(leader)
}

// notify sends on leaderCh without blocking; the caller holds s.mu. With a buffer
// of 16 a test would have to flip leadership 16 times without reading to drop one.
func (s *Store) notify(v bool) {
	select {
	case s.leaderCh <- v:
	default:
	}
}

func (s *Store) Apply(ctx context.Context, cmd api.Command) (api.ApplyResult, error) {
	if err := ctx.Err(); err != nil {
		return api.ApplyResult{}, api.Errf(api.ErrNoQuorum, "context done: %v", err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.leader || s.closed {
		return api.ApplyResult{}, api.Errf(api.ErrNotLeader, "memstore is not leader")
	}
	s.applied++
	return state.Apply(&s.st, cmd), nil
}

func (s *Store) LinearizableRead(ctx context.Context) (api.ClusterState, api.RaftInfo, error) {
	if err := ctx.Err(); err != nil {
		return api.ClusterState{}, api.RaftInfo{}, api.Errf(api.ErrNoQuorum, "context done: %v", err)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if !s.leader || s.closed {
		return api.ClusterState{}, api.RaftInfo{}, api.Errf(api.ErrNotLeader, "memstore is not leader")
	}
	return s.st.Clone(), s.infoLocked(), nil
}

func (s *Store) LocalState() (api.ClusterState, api.RaftInfo) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.st.Clone(), s.infoLocked()
}

func (s *Store) IsLeader() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.leader && !s.closed
}

func (s *Store) LeaderCh() <-chan bool { return s.leaderCh }

// Close stops the store: it reports role "shutdown", sends false on LeaderCh if it
// was leader, and rejects further Apply calls. Idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.leader {
		s.notify(false)
	}
	s.closed = true
	s.leader = false
	return nil
}

func (s *Store) infoLocked() api.RaftInfo {
	info := api.RaftInfo{
		SchedulerID:  SchedulerID,
		Role:         "follower",
		Term:         s.term,
		CommitIndex:  s.applied,
		AppliedIndex: s.applied,
	}
	switch {
	case s.closed:
		info.Role = "shutdown"
	case s.leader:
		info.Role = "leader"
		info.LeaderID = SchedulerID
	}
	return info
}
