package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"time"

	"tide/internal/api"
)

// heartbeatOnce is one tick of the heartbeat loop (§8 steps 1-5).
func (a *Agent) heartbeatOnce(ctx context.Context) {
	req := api.HeartbeatRequest{NodeID: a.nodeID, Addr: a.node.HTTP, Slots: a.node.Slots, Running: a.running()}

	for attempt := 0; attempt < 2; attempt++ {
		status, resp, eb, err := a.postHeartbeat(ctx, a.guess, req)
		switch {
		case err == nil && status == http.StatusOK:
			// step 3: stop exactly the released (replica, generation) pairs
			for _, rel := range resp.Release {
				a.removeIf(rel.ReplicaID, rel.Generation)
			}
			return

		case err == nil && status == http.StatusMisdirectedRequest && eb.LeaderHTTP != "":
			// step 4: switch the guess and resend once immediately
			a.guess = eb.LeaderHTTP
			continue

		default:
			// step 5: network error, 503, or 421 without a hint
			a.guess = a.nextScheduler(a.guess)
			return
		}
	}
}

func (a *Agent) postHeartbeat(ctx context.Context, addr string, hb api.HeartbeatRequest) (int, api.HeartbeatResponse, api.ErrorBody, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()

	body, _ := json.Marshal(hb)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+api.PathHeartbeat, bytes.NewReader(body))
	if err != nil {
		return 0, api.HeartbeatResponse{}, api.ErrorBody{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.http.Do(req)
	if err != nil {
		return 0, api.HeartbeatResponse{}, api.ErrorBody{}, err
	}
	defer resp.Body.Close()

	var out api.HeartbeatResponse
	var eb api.ErrorBody
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			return 0, out, eb, err
		}
	} else {
		_ = json.NewDecoder(resp.Body).Decode(&eb)
	}
	return resp.StatusCode, out, eb, nil
}

// nextScheduler returns the scheduler after addr in config order. An address
// not in the config (a leader hint) moves the guess back to the first scheduler.
func (a *Agent) nextScheduler(addr string) string {
	list := a.cfg.Cluster.Schedulers
	if len(list) == 0 {
		return addr
	}
	for i, s := range list {
		if s.HTTP == addr {
			return list[(i+1)%len(list)].HTTP
		}
	}
	return list[0].HTTP
}
