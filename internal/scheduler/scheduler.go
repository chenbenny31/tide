// Package scheduler is TIDE's control logic (design doc v1.1, §7): placement,
// reconciler, dispatch, failure detector and the scheduler HTTP API.
// Everything durable goes through api.Store; leader memory is lost on step-down.
package scheduler

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"tide/internal/api"
	"tide/internal/config"
)

type dispatchKey struct {
	replicaID  string
	generation uint64
}

type dispatchState struct {
	inFlight bool
	attempts int
	nextAt   time.Time // no new attempt before this time
	done     bool      // 409 stale_generation: never dispatch this key again
}

type Scheduler struct {
	cfg   config.Config
	id    string
	store api.Store
	log   *slog.Logger
	now   func() time.Time
	http  *http.Client
	reg   *prometheus.Registry
	m     *metrics

	// mu guards the leader memory below. It is reset on every leadership change.
	mu       sync.Mutex
	epoch    uint64                         // bumped on every leadership change
	lastSeen map[string]time.Time           // node_id -> last heartbeat (or grace start)
	missing  map[dispatchKey]int            // (replica, generation) -> heartbeats missing a ready replica
	tracker  map[dispatchKey]*dispatchState // (replica, generation) -> dispatch progress
	cancel   context.CancelFunc             // stops the leader loops

	lastRole api.RaftInfo // last role/term/leader logged as raft_role_changed
}

func New(cfg config.Config, id string, store api.Store, log *slog.Logger) *Scheduler {
	// SPEC-GAP(§13): obs.NewRegistry (WS3) is not merged yet, so the scheduler keeps
	// its own registry; switch to obs.NewRegistry once it lands.
	reg := prometheus.NewRegistry()
	return &Scheduler{
		cfg:      cfg,
		id:       id,
		store:    store,
		log:      log,
		now:      time.Now,
		http:     &http.Client{},
		reg:      reg,
		m:        newMetrics(reg),
		lastSeen: map[string]time.Time{},
		missing:  map[dispatchKey]int{},
		tracker:  map[dispatchKey]*dispatchState{},
	}
}

// Run follows leadership changes and keeps the metrics up to date until ctx ends.
func (s *Scheduler) Run(ctx context.Context) error {
	observe := time.NewTicker(250 * time.Millisecond)
	defer observe.Stop()
	defer s.stepDown()
	for {
		select {
		case <-ctx.Done():
			return nil
		case isLeader := <-s.store.LeaderCh():
			if isLeader {
				s.becomeLeader(ctx)
			} else {
				s.stepDown()
			}
		case <-observe.C:
			s.observe()
		}
	}
}

// becomeLeader starts the reconciler and detector with fresh leader memory (§7, Leadership).
func (s *Scheduler) becomeLeader(parent context.Context) {
	st, _ := s.store.LocalState()
	now := s.now()

	s.mu.Lock()
	if s.cancel != nil {
		s.cancel()
	}
	s.epoch++
	s.lastSeen = map[string]time.Time{}
	for id, n := range st.Nodes {
		// grace period: a new leader never declares a node lost on its first tick
		if n.Status == api.NodeAlive {
			s.lastSeen[id] = now
		}
	}
	s.missing = map[dispatchKey]int{}
	s.tracker = map[dispatchKey]*dispatchState{}
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.mu.Unlock()

	go s.every(ctx, s.cfg.Scheduler.ReconcileInterval(), s.reconcileOnce)
	go s.every(ctx, s.cfg.Scheduler.DetectorInterval(), s.detectOnce)
}

// stepDown cancels the leader loops and discards all leader memory.
func (s *Scheduler) stepDown() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cancel != nil {
		s.cancel()
		s.cancel = nil
	}
	s.epoch++
	s.lastSeen = map[string]time.Time{}
	s.missing = map[dispatchKey]int{}
	s.tracker = map[dispatchKey]*dispatchState{}
}

func (s *Scheduler) every(ctx context.Context, d time.Duration, f func(context.Context)) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			f(ctx)
		}
	}
}

// apply sends cmd to the store and records tide_sched_apply_total.
func (s *Scheduler) apply(ctx context.Context, cmd api.Command) (api.ApplyResult, error) {
	res, err := s.store.Apply(ctx, cmd)
	result := "ok"
	if err != nil {
		result = "error"
	} else if !res.OK {
		result = "rejected"
	}
	s.m.applyTotal.WithLabelValues(string(cmd.Type), result).Inc()
	return res, err
}

// observe refreshes the gauges and logs raft_role_changed when role, term or leader moves.
func (s *Scheduler) observe() {
	st, info := s.store.LocalState()
	s.m.update(st, info)
	if info.Role != s.lastRole.Role || info.Term != s.lastRole.Term || info.LeaderID != s.lastRole.LeaderID {
		s.log.Info("raft_role_changed", "role", info.Role, "term", info.Term, "leader_id", info.LeaderID)
		s.lastRole = info
	}
}
