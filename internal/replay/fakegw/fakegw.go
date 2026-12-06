// Package fakegw is WS3's stand-in for the WS4 gateway. It serves
// POST /v1/generate with the real wire format (status codes, ErrorBody, SSE
// events, X-Tide-Replica) over a few in-process replicas that admit at most
// MaxActive requests each and emit one token per step.
//
// It exists so the replayer, Prometheus scrape config, docker-compose bench
// profile and analysis scripts can be exercised before the real gateway and
// simulator land. It is not a model of the system: use sim/ and the offline
// model for numbers.
package fakegw

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"time"

	"tide/internal/api"
)

type Options struct {
	Replicas  int           // number of fake replicas, ids r-0001..
	MaxActive int           // admitted requests per replica before HTTP 429
	Step      time.Duration // time per token, including the first
	Policy    string        // api.PolicyRandom | api.PolicyLeastInflight
	Seed      int64
}

type replica struct {
	id     string
	active int
	dead   bool
	kill   chan struct{} // closed when the replica is killed
}

type Gateway struct {
	opt Options

	mu       sync.Mutex
	rng      *rand.Rand
	replicas []*replica
}

func New(opt Options) *Gateway {
	if opt.Replicas < 1 {
		opt.Replicas = 2
	}
	if opt.MaxActive < 1 {
		opt.MaxActive = 4
	}
	if opt.Policy == "" {
		opt.Policy = api.PolicyLeastInflight
	}
	g := &Gateway{opt: opt, rng: rand.New(rand.NewSource(opt.Seed))}
	for i := 1; i <= opt.Replicas; i++ {
		g.replicas = append(g.replicas, &replica{id: api.ReplicaIDFor(i), kill: make(chan struct{})})
	}
	return g
}

// Kill makes a replica fail fast: open streams end without a done event and new
// requests routed to it get 502 upstream_unreachable, like a dead agent behind a
// stale route.
func (g *Gateway) Kill(replicaID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, r := range g.replicas {
		if r.id == replicaID && !r.dead {
			r.dead = true
			close(r.kill)
		}
	}
}

func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathGenerate, g.handleGenerate)
	mux.HandleFunc("GET "+api.PathHealth, func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok")) })
	return mux
}

func (g *Gateway) pick() *replica {
	if g.opt.Policy == api.PolicyRandom {
		return g.replicas[g.rng.Intn(len(g.replicas))]
	}
	best := g.replicas[0]
	for _, r := range g.replicas[1:] {
		if r.active < best.active {
			best = r
		}
	}
	return best
}

func (g *Gateway) handleGenerate(w http.ResponseWriter, r *http.Request) {
	var req api.GenerateRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.InputTokens < 1 || req.OutputTokens < 1 {
		writeError(w, http.StatusBadRequest, api.ErrBadRequest, "bad body")
		return
	}

	g.mu.Lock()
	rep := g.pick()
	switch {
	case rep.dead:
		g.mu.Unlock()
		writeError(w, http.StatusBadGateway, api.ErrUpstreamUnreachable, "replica "+rep.id+" is down")
		return
	case rep.active >= g.opt.MaxActive:
		g.mu.Unlock()
		writeError(w, http.StatusTooManyRequests, api.ErrCapacity, "replica "+rep.id+" is full")
		return
	}
	rep.active++
	kill := rep.kill
	g.mu.Unlock()
	defer func() {
		g.mu.Lock()
		rep.active--
		g.mu.Unlock()
	}()

	f, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set(api.HeaderReplica, rep.id)
	w.WriteHeader(http.StatusOK)
	f.Flush()

	tick := time.NewTicker(maxDur(g.opt.Step, time.Microsecond))
	defer tick.Stop()
	for i := 0; i < req.OutputTokens; i++ {
		select {
		case <-tick.C:
		case <-kill:
			return // connection closes without done: stream_broken at the client
		case <-r.Context().Done():
			return
		}
		fmt.Fprintf(w, "event: %s\ndata: {\"i\":%d}\n\n", api.EventToken, i)
		f.Flush()
	}
	done, _ := json.Marshal(api.DoneEvent{Tokens: req.OutputTokens, ReplicaID: rep.id})
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", api.EventDone, done)
	f.Flush()
}

func writeError(w http.ResponseWriter, status int, code api.ErrorCode, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(api.ErrorBody{Code: code, Message: msg})
}

func maxDur(a, b time.Duration) time.Duration {
	if a > b {
		return a
	}
	return b
}
