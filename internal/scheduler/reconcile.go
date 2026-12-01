package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"tide/internal/api"
)

// reconcileOnce is one reconciler tick (§7): place pending replicas in seq order,
// then make sure every assigned replica has a dispatch in flight.
func (s *Scheduler) reconcileOnce(ctx context.Context) {
	st, _ := s.store.LocalState()

	// step 2: assign pending replicas in seq order until placement or Apply fails
	for _, r := range sortedReplicas(st, api.ReplicaPending) {
		nodeID, slot, ok := Place(st)
		if !ok {
			break
		}
		res, err := s.apply(ctx, api.Command{Type: api.CmdAssign, Assign: &api.AssignCmd{
			ReplicaID: r.ReplicaID, NodeID: nodeID, Slot: slot, ExpectedGeneration: r.Generation,
		}})
		if err != nil || !res.OK {
			break
		}
		s.log.Info("assign_committed", "replica_id", r.ReplicaID, "node_id", nodeID,
			"slot", slot, "generation", res.Generation)
		// update the local copy before placing the next replica
		r.Generation = res.Generation
		r.Status = api.ReplicaAssigned
		st.Replicas[r.ReplicaID] = r
		st.Bindings[r.ReplicaID] = api.Binding{
			ReplicaID: r.ReplicaID, NodeID: nodeID, Slot: slot, Generation: res.Generation,
		}
	}

	// step 3: one dispatch per (replica, generation), honoring the retry backoff
	now := s.now()
	for _, r := range sortedReplicas(st, api.ReplicaAssigned) {
		b, ok := st.Bindings[r.ReplicaID]
		if !ok {
			continue
		}
		key := dispatchKey{r.ReplicaID, b.Generation}

		s.mu.Lock()
		ds := s.tracker[key]
		if ds == nil {
			ds = &dispatchState{}
			s.tracker[key] = ds
		}
		skip := ds.done || ds.inFlight || now.Before(ds.nextAt)
		if !skip {
			ds.inFlight = true
		}
		epoch := s.epoch
		s.mu.Unlock()

		if !skip {
			go s.dispatch(ctx, epoch, b, st.Nodes[b.NodeID].Addr)
		}
	}
}

// dispatch sends PUT /v1/replicas/{id} to the bound agent and acts on the answer (§7 step 3).
func (s *Scheduler) dispatch(ctx context.Context, epoch uint64, b api.Binding, addr string) {
	key := dispatchKey{b.ReplicaID, b.Generation}
	status, code, err := s.putBinding(ctx, b, addr)
	if ctx.Err() != nil {
		return // leadership ended; the next leader re-dispatches
	}

	switch {
	case err == nil && status == http.StatusOK:
		s.m.dispatch.WithLabelValues("ok").Inc()
		res, aerr := s.apply(ctx, api.Command{Type: api.CmdMarkReady, MarkReady: &api.MarkReadyCmd{
			ReplicaID: b.ReplicaID, Generation: b.Generation,
		}})
		if aerr == nil && res.OK {
			s.log.Info("replica_ready", "replica_id", b.ReplicaID, "generation", b.Generation)
		}
		s.mu.Lock()
		if s.epoch == epoch {
			if aerr != nil {
				// SPEC-GAP(§7): mark_ready failed with no_quorum/not_leader. We clear the
				// in-flight flag without counting an attempt; the agent's PUT is idempotent.
				if ds := s.tracker[key]; ds != nil {
					ds.inFlight = false
				}
			} else {
				delete(s.tracker, key)
			}
		}
		s.mu.Unlock()

	case err == nil && status == http.StatusConflict && code == api.ErrStaleGeneration:
		s.m.dispatch.WithLabelValues("stale").Inc()
		s.log.Info("dispatch_failed", "replica_id", b.ReplicaID, "generation", b.Generation,
			"attempt", 0, "error", "stale_generation")
		s.mu.Lock()
		if ds := s.tracker[key]; s.epoch == epoch && ds != nil {
			ds.inFlight = false
			ds.done = true
		}
		s.mu.Unlock()

	default:
		s.m.dispatch.WithLabelValues("error").Inc()
		if err == nil {
			err = fmt.Errorf("status %d %s", status, code)
		}
		s.mu.Lock()
		ds := s.tracker[key]
		if s.epoch != epoch || ds == nil {
			s.mu.Unlock()
			return
		}
		ds.attempts++
		ds.inFlight = false
		ds.nextAt = s.now().Add(s.cfg.Scheduler.DispatchRetryBackoff())
		attempts := ds.attempts
		giveUp := attempts >= s.cfg.Scheduler.DispatchMaxAttempts
		if giveUp {
			delete(s.tracker, key)
		}
		s.mu.Unlock()

		s.log.Warn("dispatch_failed", "replica_id", b.ReplicaID, "generation", b.Generation,
			"attempt", attempts, "error", err.Error())
		if giveUp {
			res, aerr := s.apply(ctx, api.Command{Type: api.CmdUnassign, Unassign: &api.UnassignCmd{
				ReplicaID: b.ReplicaID, Generation: b.Generation,
			}})
			if aerr == nil && res.OK {
				s.log.Info("replica_unassigned", "replica_id", b.ReplicaID,
					"generation", b.Generation, "reason", "dispatch_failed")
			}
		}
	}
}

// putBinding returns the HTTP status and, for non-2xx answers, the ErrorBody code.
func (s *Scheduler) putBinding(ctx context.Context, b api.Binding, addr string) (int, api.ErrorCode, error) {
	ctx, cancel := context.WithTimeout(ctx, s.cfg.Scheduler.DispatchTimeout())
	defer cancel()

	body, _ := json.Marshal(api.ApplyBindingRequest{Generation: b.Generation, Slot: b.Slot})
	url := "http://" + addr + strings.Replace(api.PathReplica, "{replica_id}", b.ReplicaID, 1)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, url, bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.http.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		var out api.ApplyBindingResponse
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return 0, "", fmt.Errorf("decode apply binding response: %w", err)
		}
		if out.Generation != b.Generation {
			return 0, "", fmt.Errorf("agent answered generation %d, want %d", out.Generation, b.Generation)
		}
		return http.StatusOK, "", nil
	}
	var eb api.ErrorBody
	_ = json.NewDecoder(resp.Body).Decode(&eb)
	return resp.StatusCode, eb.Code, nil
}

// detectOnce marks alive nodes lost after node_lost_after_ms without a heartbeat (§7).
func (s *Scheduler) detectOnce(ctx context.Context) {
	st, _ := s.store.LocalState()
	now := s.now()
	limit := s.cfg.Scheduler.NodeLostAfter()

	ids := make([]string, 0, len(st.Nodes))
	for id, n := range st.Nodes {
		if n.Status == api.NodeAlive {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)

	for _, id := range ids {
		s.mu.Lock()
		seen, ok := s.lastSeen[id]
		if !ok {
			s.lastSeen[id] = now
		}
		s.mu.Unlock()
		if !ok || now.Sub(seen) <= limit {
			continue
		}
		res, err := s.apply(ctx, api.Command{Type: api.CmdMarkNodeLost, MarkNodeLost: &api.MarkNodeLostCmd{NodeID: id}})
		if err == nil && res.OK {
			s.log.Warn("node_lost", "node_id", id)
		}
	}
}

// sortedReplicas returns the replicas with the given status in seq order.
func sortedReplicas(st api.ClusterState, status api.ReplicaStatus) []api.Replica {
	out := []api.Replica{}
	for _, r := range st.Replicas {
		if r.Status == status {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(a, b int) bool { return out[a].Seq < out[b].Seq })
	return out
}
