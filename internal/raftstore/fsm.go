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

// snapshotData is what a snapshot holds: the state and the index it was taken at,
// so AppliedIndex is right again after a restart from a snapshot.
type snapshotData struct {
	Applied uint64           `json:"applied"`
	State   api.ClusterState `json:"state"`
}

// Snapshot saves the whole ClusterState as JSON so Raft can trim old log entries.
func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	st, applied := f.copyState()
	data, err := json.Marshal(snapshotData{Applied: applied, State: st})
	if err != nil {
		return nil, err
	}
	return snapshot(data), nil
}

// Restore replaces the state with one saved by Snapshot.
func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	d := snapshotData{State: api.NewClusterState()}
	if err := json.NewDecoder(rc).Decode(&d); err != nil {
		return err
	}
	st := d.State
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
	f.applied = d.Applied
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
