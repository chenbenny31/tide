// Package gateway is TIDE's single request router (design doc §10).
//
// It keeps a bounded-staleness copy of the scheduler leader's catalog, routes
// each POST /v1/generate to one ready replica (random or least_inflight), and
// relays the agent's SSE stream back. It routes each request exactly once and
// never retries: safety does not depend on the gateway, because a stale route is
// rejected by the agent's generation check.
package gateway

import (
	"context"
	"log/slog"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/obs"
)

// Gateway is the gateway process's state. Create it with New.
type Gateway struct {
	cfg    config.Config
	log    *slog.Logger
	policy string

	now      func() time.Time
	catalogC *http.Client // gateway -> scheduler
	upstream *http.Client // gateway -> agent
	dial     func(ctx context.Context, network, addr string) (net.Conn, error)

	reg *prometheus.Registry
	m   *metrics

	mu         sync.Mutex
	rng        *rand.Rand
	inflight   map[string]int
	replicas   []api.CatalogEntry
	lastOK     time.Time
	static     bool
	started    time.Time
	guessIdx   int             // index of the leader guess in cfg.Cluster.Schedulers
	guessAddr  string          // leader guess host:port; may come from a 421 hint
	loggedErrs map[string]bool // catalog_refresh_failed messages logged since the last success
}

// New builds a gateway from the whole config. The routing policy is
// cfg.Gateway.Policy; cmd/gateway applies its --policy flag before calling New.
func New(cfg config.Config, log *slog.Logger) *Gateway {
	if log == nil {
		log = slog.Default()
	}
	policy := cfg.Gateway.Policy
	if policy != api.PolicyRandom && policy != api.PolicyLeastInflight {
		// SPEC-GAP(§4): an unknown policy has no defined behaviour; fall back to the
		// default in tide.local.yaml rather than refusing to start.
		log.Warn("unknown gateway policy, using least_inflight", "policy", policy)
		policy = api.PolicyLeastInflight
	}
	g := &Gateway{
		cfg:        cfg,
		log:        log,
		policy:     policy,
		now:        time.Now,
		rng:        rand.New(rand.NewSource(cfg.Gateway.Seed)),
		inflight:   map[string]int{},
		loggedErrs: map[string]bool{},
		catalogC:   &http.Client{Timeout: time.Second},
	}
	if len(cfg.Cluster.Schedulers) > 0 {
		g.guessAddr = cfg.Cluster.Schedulers[0].HTTP
	}
	dialer := &net.Dialer{KeepAlive: 30 * time.Second}
	g.dial = dialer.DialContext
	connectTimeout := cfg.Gateway.UpstreamConnectTimeout()
	g.upstream = &http.Client{
		// No overall timeout: the per-request context carries the 60 s deadline.
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
				if connectTimeout > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, connectTimeout)
					defer cancel()
				}
				return g.dial(ctx, network, addr)
			},
			MaxIdleConns:        1000,
			MaxIdleConnsPerHost: 1000,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true, // SSE must not be buffered by gzip
		},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	g.started = g.now()
	g.reg, g.m = newMetrics(g)
	return g
}

// Policy returns the routing policy in use.
func (g *Gateway) Policy() string { return g.policy }

// Registry returns the Prometheus registry served on /metrics.
func (g *Gateway) Registry() *prometheus.Registry { return g.reg }

// UseStaticCatalog installs a fixed catalog that never goes stale and makes Run
// skip the refresher. It backs cmd/gateway --static-catalog (used until M2).
func (g *Gateway) UseStaticCatalog(c api.CatalogResponse) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.static = true
	g.replicas = append([]api.CatalogEntry(nil), c.Replicas...)
	g.lastOK = g.now()
	g.m.catalogReplicas.Set(float64(len(g.replicas)))
}

// Handler serves POST /v1/generate, GET /healthz and GET /metrics.
func (g *Gateway) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+api.PathGenerate, g.handleGenerate)
	mux.HandleFunc("GET "+api.PathHealth, func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.Handle("GET "+api.PathMetrics, obs.MetricsHandler(g.reg))
	return mux
}

// pick chooses one replica and counts it in flight. It returns the error code
// to answer with when no replica can be chosen. The caller must call release.
// Routing never sees the request, so it cannot read OutputTokens.
func (g *Gateway) pick() (api.CatalogEntry, api.ErrorCode) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.usableLocked() {
		return api.CatalogEntry{}, api.ErrCatalogUnavailable
	}
	if len(g.replicas) == 0 {
		return api.CatalogEntry{}, api.ErrNoReadyReplica
	}
	var chosen api.CatalogEntry
	switch g.policy {
	case api.PolicyRandom:
		chosen = g.replicas[g.rng.Intn(len(g.replicas))]
	default: // least_inflight: fewest in flight here, ties uniformly at random
		best := -1
		var ties []api.CatalogEntry
		for _, r := range g.replicas {
			n := g.inflight[r.ReplicaID]
			switch {
			case best < 0 || n < best:
				best, ties = n, append(ties[:0], r)
			case n == best:
				ties = append(ties, r)
			}
		}
		chosen = ties[g.rng.Intn(len(ties))]
	}
	g.inflight[chosen.ReplicaID]++
	g.m.inflight.WithLabelValues(chosen.ReplicaID).Set(float64(g.inflight[chosen.ReplicaID]))
	return chosen, ""
}

// release ends one in-flight request on replicaID, whatever its outcome.
func (g *Gateway) release(replicaID string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.inflight[replicaID]--
	g.m.inflight.WithLabelValues(replicaID).Set(float64(g.inflight[replicaID]))
	if g.inflight[replicaID] <= 0 {
		delete(g.inflight, replicaID)
	}
}

// Inflight returns this gateway's in-flight count for replicaID.
func (g *Gateway) Inflight(replicaID string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.inflight[replicaID]
}
