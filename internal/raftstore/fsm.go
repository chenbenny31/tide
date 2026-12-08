package raftstore

import (
	"encoding/json"
	"io"
	"sync"

	"github.com/hashicorp/raft"

	"tide/internal/api"
	"tide/internal/state"
)

// fsm is the Raft state machine. Raft calls Apply once per committed entry,
// in log order, on every scheduler.
type fsm struct {
	mu      sync.RWMutex
	st      api.ClusterState
	applied uint64 // index of the last log entry applied
}

func newFSM() *fsm { return &fsm{st: api.NewClusterState()} }

// Apply decodes the command and runs state.Apply under the write lock.
func (f *fsm) Apply(l *raft.Log) interface{} {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.applied = l.Index
	var cmd api.Command
	if err := json.Unmarshal(l.Data, &cmd); err != nil {
		return api.ApplyResult{OK: false, Code: api.ErrBadRequest}
	}
	return state.Apply(&f.st, cmd)
}

// copyState returns a deep copy and the applied index, under the read lock.
func (f *fsm) copyState() (api.ClusterState, uint64) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.st.Clone(), f.applied
}

// Snapshot saves the whole ClusterState as JSON so Raft can trim old log entries.
func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	st, _ := f.copyState()
	data, err := json.Marshal(st)
	if err != nil {
		return nil, err
	}
	return snapshot(data), nil
}

// Restore replaces the state with one saved by Snapshot.
func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	st := api.NewClusterState()
	if err := json.NewDecoder(rc).Decode(&st); err != nil {
		return err
	}
	// JSON "null" would leave a map nil; keep them usable.
	if st.Nodes == nil {
		st.Nodes = map[string]api.Node{}
	}
	if st.Replicas == nil {
		st.Replicas = map[string]api.Replica{}
	}
	if st.Bindings == nil {
		st.Bindings = map[string]api.Binding{}
	}
	f.mu.Lock()
	f.st = st
	f.mu.Unlock()
	return nil
}

type snapshot []byte

func (s snapshot) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s); err != nil {
		sink.Cancel()
		return err
	}
	return sink.Close()
}

func (s snapshot) Release() {}
