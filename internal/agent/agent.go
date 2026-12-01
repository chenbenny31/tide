// Package agent is TIDE's node agent (design doc v1.1, §8): it hosts simulated
// replicas, fences every command and request by generation, and reports what it
// runs through heartbeats. It keeps nothing on disk.
package agent

import (
	"context"
	"log/slog"
	"net/http"
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"tide/internal/api"
	"tide/internal/config"
)

const (
	stateStarting = "starting"
	stateRunning  = "running"
)

type entry struct {
	generation uint64
	slot       int
	state      string // stateStarting | stateRunning
	engine     api.Engine
}

type Agent struct {
	cfg     config.Config
	nodeID  string
	node    config.NodeEntry
	factory api.EngineFactory
	log     *slog.Logger
	http    *http.Client
	reg     *prometheus.Registry
	m       *metrics

	// startDelay simulates model load time; tests replace it.
	startDelay func()

	mu       sync.Mutex
	replicas map[string]*entry        // replica_id -> registry entry
	locks    map[string]chan struct{} // replica_id -> lock, so two PUTs never interleave

	guess string // leader HTTP address guess; touched only by the heartbeat loop
}

func New(cfg config.Config, nodeID string, factory api.EngineFactory, log *slog.Logger) *Agent {
	node, ok := cfg.NodeByID(nodeID)
	if !ok {
		// SPEC-GAP(§8): New has no error return. cmd/agent must check the id;
		// here we log and keep going, and every heartbeat will be rejected with 400.
		log.Error("node id not in config", "node_id", nodeID)
	}
	guess := ""
	if len(cfg.Cluster.Schedulers) > 0 {
		guess = cfg.Cluster.Schedulers[0].HTTP
	}
	// SPEC-GAP(§13): obs.NewRegistry (WS3) is not merged yet; the agent keeps its own registry.
	reg := prometheus.NewRegistry()
	a := &Agent{
		cfg:      cfg,
		nodeID:   nodeID,
		node:     node,
		factory:  factory,
		log:      log,
		http:     &http.Client{},
		reg:      reg,
		m:        newMetrics(reg),
		replicas: map[string]*entry{},
		locks:    map[string]chan struct{}{},
		guess:    guess,
	}
	a.startDelay = func() { time.Sleep(cfg.Agent.ReplicaStart()) }
	return a
}

// Run is the heartbeat loop (§8). The first heartbeat goes out at once.
func (a *Agent) Run(ctx context.Context) error {
	beat := time.NewTicker(a.cfg.Agent.HeartbeatInterval())
	defer beat.Stop()
	gauges := time.NewTicker(500 * time.Millisecond)
	defer gauges.Stop()

	a.heartbeatOnce(ctx)
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-beat.C:
			a.heartbeatOnce(ctx)
		case <-gauges.C:
			a.updateGauges()
		}
	}
}

// lockReplica takes the per-replica lock, or gives up when ctx ends.
func (a *Agent) lockReplica(ctx context.Context, id string) (unlock func(), err error) {
	a.mu.Lock()
	l := a.locks[id]
	if l == nil {
		l = make(chan struct{}, 1)
		a.locks[id] = l
	}
	a.mu.Unlock()
	select {
	case l <- struct{}{}:
		return func() { <-l }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// running lists every registry entry, starting or running, sorted by replica id.
func (a *Agent) running() []api.RunningReplica {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := []api.RunningReplica{}
	for id, e := range a.replicas {
		out = append(out, api.RunningReplica{ReplicaID: id, Generation: e.generation})
	}
	sort.Slice(out, func(x, y int) bool { return out[x].ReplicaID < out[y].ReplicaID })
	return out
}

// removeIf stops and removes replica id only when it still has generation gen.
func (a *Agent) removeIf(id string, gen uint64) bool {
	a.mu.Lock()
	e := a.replicas[id]
	if e == nil || e.generation != gen {
		a.mu.Unlock()
		return false
	}
	delete(a.replicas, id)
	a.mu.Unlock()
	e.engine.Stop()
	a.log.Info("replica_stopped", "replica_id", id, "generation", gen)
	return true
}

func (a *Agent) updateGauges() {
	a.mu.Lock()
	byState := map[string]int{stateStarting: 0, stateRunning: 0}
	stats := map[string]api.EngineStats{} // replica_id -> engine stats
	for id, e := range a.replicas {
		byState[e.state]++
		stats[id] = e.engine.Stats()
	}
	a.mu.Unlock()
	a.m.update(byState, stats)
}
