package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"tide/internal/api"
)

// Run refreshes the catalog every catalog_refresh_ms until ctx ends. With a
// static catalog it only waits for ctx.
func (g *Gateway) Run(ctx context.Context) error {
	g.mu.Lock()
	static := g.static
	g.mu.Unlock()
	if static {
		<-ctx.Done()
		return nil
	}
	every := g.cfg.Gateway.CatalogRefresh()
	if every <= 0 {
		every = 500 * time.Millisecond
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		g.refreshOnce(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// usableLocked reports whether the cached catalog may be used for routing:
// static, or refreshed within catalog_max_staleness_ms. Caller holds g.mu.
func (g *Gateway) usableLocked() bool {
	if g.static {
		return true
	}
	if g.lastOK.IsZero() {
		return false
	}
	return g.now().Sub(g.lastOK) <= g.cfg.Gateway.CatalogMaxStaleness()
}

// refreshOnce fetches the catalog from the leader guess. On 421 with a hint it
// switches the guess and retries once; on any other failure it moves the guess
// to the next scheduler in config order for the next tick.
func (g *Gateway) refreshOnce(ctx context.Context) {
	g.mu.Lock()
	addr := g.guessAddr
	g.mu.Unlock()

	cat, hint, err := g.fetchCatalog(ctx, addr)
	if err != nil && hint != "" {
		g.switchGuess(hint)
		addr = hint
		cat, _, err = g.fetchCatalog(ctx, addr)
	}
	if err != nil {
		if ctx.Err() != nil {
			return // shutting down
		}
		g.advanceGuess()
		// Log each distinct failure once until the next success, so a long outage
		// that rotates through all schedulers logs once per scheduler, not per tick.
		g.mu.Lock()
		msg := addr + ": " + err.Error()
		first := !g.loggedErrs[msg]
		g.loggedErrs[msg] = true
		g.mu.Unlock()
		if first {
			g.log.Warn("catalog_refresh_failed", "scheduler", addr, "error", err.Error())
		}
		return
	}

	g.mu.Lock()
	g.replicas = cat.Replicas
	g.lastOK = g.now()
	clear(g.loggedErrs)
	g.mu.Unlock()
	g.m.catalogReplicas.Set(float64(len(cat.Replicas)))
}

// fetchCatalog does one GET /v1/catalog with a 1 s timeout. On 421 it returns
// the leader hint (possibly empty) along with an error.
func (g *Gateway) fetchCatalog(ctx context.Context, addr string) (api.CatalogResponse, string, error) {
	var cat api.CatalogResponse
	if addr == "" {
		return cat, "", fmt.Errorf("no scheduler configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL(addr)+api.PathCatalog, nil)
	if err != nil {
		return cat, "", err
	}
	resp, err := g.catalogC.Do(req)
	if err != nil {
		return cat, "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return cat, "", err
	}
	switch resp.StatusCode {
	case http.StatusOK:
		if err := json.Unmarshal(body, &cat); err != nil {
			return cat, "", fmt.Errorf("decode catalog: %w", err)
		}
		if cat.Replicas == nil {
			cat.Replicas = []api.CatalogEntry{}
		}
		return cat, "", nil
	case http.StatusMisdirectedRequest:
		var eb api.ErrorBody
		_ = json.Unmarshal(body, &eb)
		hint := strings.TrimSpace(eb.LeaderHTTP)
		if hint == addr {
			hint = "" // a hint pointing back at itself would loop
		}
		return cat, hint, fmt.Errorf("421 not_leader (leader_http %q)", eb.LeaderHTTP)
	default:
		var eb api.ErrorBody
		_ = json.Unmarshal(body, &eb)
		return cat, "", fmt.Errorf("status %d %s", resp.StatusCode, eb.Code)
	}
}

// switchGuess points the leader guess at a 421 hint, and keeps the config
// index in step when the hint is a configured scheduler.
func (g *Gateway) switchGuess(addr string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.guessAddr = addr
	for i, s := range g.cfg.Cluster.Schedulers {
		if s.HTTP == addr || baseURL(s.HTTP) == baseURL(addr) {
			g.guessIdx = i
		}
	}
}

// advanceGuess moves the leader guess to the next scheduler in config order.
func (g *Gateway) advanceGuess() {
	g.mu.Lock()
	defer g.mu.Unlock()
	n := len(g.cfg.Cluster.Schedulers)
	if n == 0 {
		return
	}
	g.guessIdx = (g.guessIdx + 1) % n
	g.guessAddr = g.cfg.Cluster.Schedulers[g.guessIdx].HTTP
}

// leaderGuess returns the current guess (for tests and logs).
func (g *Gateway) leaderGuess() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.guessAddr
}

// catalogAge is the age of the cached catalog for the catalog_age_seconds gauge.
func (g *Gateway) catalogAge() float64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case g.static:
		return 0
	case g.lastOK.IsZero():
		return g.now().Sub(g.started).Seconds()
	default:
		return g.now().Sub(g.lastOK).Seconds()
	}
}

// baseURL turns a config address (host:port) into an http URL. A value that
// already has a scheme is used as is.
func baseURL(addr string) string {
	addr = strings.TrimRight(addr, "/")
	if strings.Contains(addr, "://") {
		return addr
	}
	return "http://" + addr
}
