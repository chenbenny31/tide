package scheduler

import (
	"encoding/json"
	"net/http"
	"sort"

	"github.com/prometheus/client_golang/prometheus/promhttp"

	"tide/internal/api"
)

// Handler serves the scheduler HTTP API (§7).
func (s *Scheduler) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathDesired, s.handleDesired)
	mux.HandleFunc("GET "+api.PathCatalog, s.handleCatalog)
	mux.HandleFunc("POST "+api.PathHeartbeat, s.handleHeartbeat)
	mux.HandleFunc("GET "+api.PathState, s.handleState)
	mux.HandleFunc("GET "+api.PathHealth, func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.Handle("GET "+api.PathMetrics, promhttp.HandlerFor(s.reg, promhttp.HandlerOpts{}))
	return mux
}

func (s *Scheduler) handleDesired(w http.ResponseWriter, r *http.Request) {
	if !s.store.IsLeader() {
		s.writeNotLeader(w)
		return
	}
	var req api.SetDesiredRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "decode body: "+err.Error())
		return
	}
	res, err := s.apply(r.Context(), api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: req.Replicas}})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if !res.OK {
		writeError(w, statusForRejection(res.Code), res.Code, "set_desired rejected")
		return
	}
	created := res.Created
	if created == nil {
		created = []string{}
	}
	writeJSON(w, http.StatusOK, api.SetDesiredResponse{Desired: req.Replicas, Created: created})
}

func (s *Scheduler) handleCatalog(w http.ResponseWriter, r *http.Request) {
	st, info, err := s.store.LinearizableRead(r.Context())
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	entries := []api.CatalogEntry{}
	for id, rep := range st.Replicas {
		b, bound := st.Bindings[id]
		node := st.Nodes[b.NodeID]
		if rep.Status != api.ReplicaReady || !bound || node.Status != api.NodeAlive {
			continue
		}
		entries = append(entries, api.CatalogEntry{
			ReplicaID: id, NodeID: b.NodeID, Addr: node.Addr, Generation: b.Generation,
		})
	}
	sort.Slice(entries, func(a, b int) bool { return entries[a].ReplicaID < entries[b].ReplicaID })
	writeJSON(w, http.StatusOK, api.CatalogResponse{Term: info.Term, Index: info.AppliedIndex, Replicas: entries})
}

// handleHeartbeat follows §7, Heartbeat handler, steps 1-5.
func (s *Scheduler) handleHeartbeat(w http.ResponseWriter, r *http.Request) {
	if !s.store.IsLeader() {
		s.writeNotLeader(w)
		return
	}
	var hb api.HeartbeatRequest
	if err := json.NewDecoder(r.Body).Decode(&hb); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "decode body: "+err.Error())
		return
	}
	if hb.NodeID == "" || hb.Slots < 1 {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "node_id and slots >= 1 are required")
		return
	}

	// step 1
	s.mu.Lock()
	s.lastSeen[hb.NodeID] = s.now()
	s.mu.Unlock()

	// step 2
	st, _ := s.store.LocalState()
	node, known := st.Nodes[hb.NodeID]
	if !known || node.Status == api.NodeLost || node.Addr != hb.Addr || node.Slots != hb.Slots {
		res, err := s.apply(r.Context(), api.Command{Type: api.CmdRegisterNode, RegisterNode: &api.RegisterNodeCmd{
			NodeID: hb.NodeID, Addr: hb.Addr, Slots: hb.Slots,
		}})
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if !res.OK {
			writeError(w, statusForRejection(res.Code), res.Code, "register_node rejected")
			return
		}
		st, _ = s.store.LocalState()
	}

	// step 3: release running entries that no binding on this node backs
	release := []api.RunningReplica{}
	running := map[string]uint64{} // replica_id -> generation the agent reports
	for _, rr := range hb.Running {
		running[rr.ReplicaID] = rr.Generation
		b, ok := st.Bindings[rr.ReplicaID]
		if !ok || b.NodeID != hb.NodeID || b.Generation != rr.Generation {
			release = append(release, rr)
			s.log.Info("heartbeat_release", "node_id", hb.NodeID, "replica_id", rr.ReplicaID, "generation", rr.Generation)
		}
	}
	sort.Slice(release, func(a, b int) bool { return release[a].ReplicaID < release[b].ReplicaID })

	// step 4: a ready replica missing from `running` twice in a row goes back to pending
	limit := s.cfg.Scheduler.ReadyMissingHeartbeats
	for id, b := range st.Bindings {
		if b.NodeID != hb.NodeID || st.Replicas[id].Status != api.ReplicaReady {
			continue
		}
		key := dispatchKey{id, b.Generation}
		gen, present := running[id]
		if present && gen == b.Generation {
			s.mu.Lock()
			delete(s.missing, key)
			s.mu.Unlock()
			continue
		}
		s.mu.Lock()
		s.missing[key]++
		count := s.missing[key]
		if count >= limit {
			delete(s.missing, key)
		}
		s.mu.Unlock()
		if count < limit {
			continue
		}
		res, err := s.apply(r.Context(), api.Command{Type: api.CmdUnassign, Unassign: &api.UnassignCmd{
			ReplicaID: id, Generation: b.Generation,
		}})
		if err == nil && res.OK {
			s.log.Warn("replica_unassigned", "replica_id", id, "generation", b.Generation, "reason", "missing_from_heartbeat")
		}
	}

	// step 5
	writeJSON(w, http.StatusOK, api.HeartbeatResponse{Release: release})
}

func (s *Scheduler) handleState(w http.ResponseWriter, _ *http.Request) {
	st, info := s.store.LocalState()
	writeJSON(w, http.StatusOK, api.StateResponse{Raft: info, State: st})
}

// writeNotLeader answers 421 with the leader's HTTP address when this node knows it.
func (s *Scheduler) writeNotLeader(w http.ResponseWriter) {
	_, info := s.store.LocalState()
	writeJSON(w, http.StatusMisdirectedRequest, api.ErrorBody{
		Code: api.ErrNotLeader, Message: "not the leader", LeaderHTTP: info.LeaderHTTP,
	})
}

// writeStoreError maps store Go errors: not_leader -> 421, everything else -> 503 no_quorum.
func (s *Scheduler) writeStoreError(w http.ResponseWriter, err error) {
	if api.CodeOf(err) == api.ErrNotLeader {
		s.writeNotLeader(w)
		return
	}
	writeError(w, http.StatusServiceUnavailable, api.ErrNoQuorum, err.Error())
}

// statusForRejection maps a state-machine rejection code to an HTTP status.
func statusForRejection(code api.ErrorCode) int {
	switch code {
	case api.ErrBadRequest:
		return http.StatusBadRequest
	case api.ErrScaleDownUnsupported:
		return http.StatusConflict
	}
	// SPEC-GAP(§7): the HTTP table only lists bad_request and scale_down_unsupported
	// for rejections; any other code is reported as 409.
	return http.StatusConflict
}

func writeError(w http.ResponseWriter, status int, code api.ErrorCode, msg string) {
	writeJSON(w, status, api.ErrorBody{Code: code, Message: msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
