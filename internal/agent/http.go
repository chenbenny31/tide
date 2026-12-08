package agent

import (
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"tide/internal/api"
	"tide/internal/obs"
	"tide/internal/sse"
)

// Handler serves the agent HTTP API (§8).
func (a *Agent) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("PUT "+api.PathReplica, a.handleApplyBinding)
	mux.HandleFunc("POST "+api.PathReplicaGenerate, a.handleGenerate)
	mux.HandleFunc("GET "+api.PathReplicas, a.handleList)
	mux.HandleFunc("GET "+api.PathHealth, func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.Handle("GET "+api.PathMetrics, obs.MetricsHandler(a.reg))
	return mux
}

// handleApplyBinding is PUT /v1/replicas/{replica_id} (§8 steps 1-4).
func (a *Agent) handleApplyBinding(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("replica_id")
	var req api.ApplyBindingRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "decode body: "+err.Error())
		return
	}
	// step 1
	if req.Slot < 0 || req.Slot >= a.node.Slots {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "slot out of range")
		return
	}

	// Holding the per-replica lock through the whole start means a second PUT for the
	// same generation waits here until the first one is running (step 3, "starting").
	unlock, err := a.lockReplica(r.Context(), id)
	if err != nil {
		return // the caller went away while waiting
	}
	defer unlock()

	a.mu.Lock()
	old := a.replicas[id]
	// step 2
	if old != nil && old.generation > req.Generation {
		a.mu.Unlock()
		a.rejectStale(w, id, old.generation, req.Generation)
		return
	}
	// step 3
	if old != nil && old.generation == req.Generation {
		a.mu.Unlock()
		writeJSON(w, http.StatusOK, api.ApplyBindingResponse{ReplicaID: id, Generation: req.Generation})
		return
	}
	// step 4: no entry or a lower generation
	if old != nil {
		delete(a.replicas, id)
	}
	e := &entry{generation: req.Generation, slot: req.Slot, state: stateStarting, engine: a.factory(id)}
	a.replicas[id] = e
	a.mu.Unlock()

	if old != nil {
		old.engine.Stop()
		a.log.Info("replica_stopped", "replica_id", id, "generation", old.generation)
	}

	a.startDelay()

	a.mu.Lock()
	if a.replicas[id] != e {
		a.mu.Unlock()
		// SPEC-GAP(§8): a heartbeat released this replica while it was starting.
		// We answer 409 stale_generation so the scheduler stops dispatching it.
		writeError(w, http.StatusConflict, api.ErrStaleGeneration, "replica released while starting")
		return
	}
	e.state = stateRunning
	a.mu.Unlock()
	a.log.Info("replica_started", "replica_id", id, "generation", req.Generation)
	writeJSON(w, http.StatusOK, api.ApplyBindingResponse{ReplicaID: id, Generation: req.Generation})
}

// handleGenerate is POST /v1/replicas/{replica_id}/generate (§8 steps 1-6).
func (a *Agent) handleGenerate(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("replica_id")

	// step 1
	a.mu.Lock()
	e := a.replicas[id]
	var have uint64
	var engine api.Engine
	ok := e != nil && e.state == stateRunning
	if ok {
		have, engine = e.generation, e.engine
	}
	a.mu.Unlock()
	if !ok {
		writeError(w, http.StatusNotFound, api.ErrUnknownReplica, "replica not running here")
		return
	}

	// step 2
	got, err := strconv.ParseUint(r.Header.Get(api.HeaderGeneration), 10, 64)
	if err != nil {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "missing or bad "+api.HeaderGeneration)
		return
	}
	if got != have {
		a.rejectStale(w, id, have, got)
		return
	}

	// step 3
	var req api.GenerateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "decode body: "+err.Error())
		return
	}

	// step 4
	seq, err := engine.Admit(req)
	if err != nil {
		switch api.CodeOf(err) {
		case api.ErrCapacity:
			reason := a.rejectReason(engine, err)
			a.m.admissionRejects.WithLabelValues(id, reason).Inc()
			a.log.Info("admission_rejected", "replica_id", id, "reason", reason)
			writeError(w, http.StatusTooManyRequests, api.ErrCapacity, err.Error())
		case api.ErrBadRequest:
			writeError(w, http.StatusBadRequest, api.ErrBadRequest, err.Error())
		default:
			// SPEC-GAP(§8): Admit only documents capacity and bad_request.
			writeError(w, http.StatusInternalServerError, api.CodeOf(err), err.Error())
		}
		return
	}

	// step 5
	sw, err := sse.NewWriter(w)
	if err != nil {
		seq.Cancel()
		writeError(w, http.StatusInternalServerError, api.ErrStreamBroken, err.Error())
		return
	}
	for {
		select {
		case ev, open := <-seq.Events():
			if !open {
				return
			}
			if err := sendSimEvent(sw, id, ev); err != nil {
				seq.Cancel()
				return
			}
		case <-r.Context().Done():
			// step 6
			seq.Cancel()
			return
		}
	}
}

func sendSimEvent(sw *sse.Writer, replicaID string, ev api.SimEvent) error {
	switch ev.Kind {
	case api.EventToken:
		return sw.Send(api.EventToken, api.TokenEvent{Index: ev.Index})
	case api.EventDone:
		return sw.Send(api.EventDone, api.DoneEvent{Tokens: ev.Index, ReplicaID: replicaID})
	case api.EventError:
		return sw.Send(api.EventError, api.ErrorEvent{Code: ev.Code, Message: string(ev.Code)})
	}
	return errors.New("unknown sim event kind " + ev.Kind)
}

// rejectReason labels a capacity rejection for tide_agent_admission_rejects_total.
// sim.Engine starts the message with "max_active:" or "kv_budget:". Any other
// message (a fake engine, or an engine stopped mid-request) falls back to the
// engine's stats: a full batch means max_active, anything else kv_budget.
func (a *Agent) rejectReason(engine api.Engine, err error) string {
	var te *api.Error
	if errors.As(err, &te) {
		for _, reason := range []string{"max_active", "kv_budget"} {
			if strings.HasPrefix(te.Message, reason+":") {
				return reason
			}
		}
	}
	if engine.Stats().Active >= a.cfg.Sim.MaxActiveSeqs {
		return "max_active"
	}
	return "kv_budget"
}

func (a *Agent) rejectStale(w http.ResponseWriter, id string, have, got uint64) {
	a.m.staleRejects.Inc()
	a.log.Info("stale_generation_rejected", "replica_id", id, "have", have, "got", got)
	writeError(w, http.StatusConflict, api.ErrStaleGeneration, "stale generation")
}

func (a *Agent) handleList(w http.ResponseWriter, _ *http.Request) {
	a.mu.Lock()
	out := []api.AgentReplica{}
	for id, e := range a.replicas {
		st := e.engine.Stats()
		out = append(out, api.AgentReplica{
			ReplicaID: id, Generation: e.generation, Slot: e.slot, State: e.state,
			Active: st.Active, KVReservedTokens: st.KVReservedTokens,
		})
	}
	a.mu.Unlock()
	sort.Slice(out, func(x, y int) bool { return out[x].ReplicaID < out[y].ReplicaID })
	writeJSON(w, http.StatusOK, out)
}

func writeError(w http.ResponseWriter, status int, code api.ErrorCode, msg string) {
	writeJSON(w, status, api.ErrorBody{Code: code, Message: msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
