package agent

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"tide/internal/agent/testutil"
	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/sim"
)

// TestAgentWithSimEngine runs the agent on the real sim.Engine (what cmd/agent
// wires in): one replica, one request through to done, then a capacity 429
// whose reason comes from the sim's message prefix.
func TestAgentWithSimEngine(t *testing.T) {
	cfg := testConfig()
	cfg.Sim = config.Sim{
		PrefillMsPerToken: 0.06, DecodeBaseMs: 20, DecodeMsPerSeq: 2,
		MaxActiveSeqs: 1, KVBudgetTokens: 12288, MaxNewTokens: 1024, TimeScale: 0.01,
	}
	a := New(cfg, "node-a", sim.NewFactory(cfg.Sim), slog.New(slog.NewTextHandler(io.Discard, nil)))
	srv := httptest.NewServer(a.Handler())
	defer srv.Close()
	h := &harness{a: a, srv: srv}

	if code, _ := h.put(t, "r-0001", 1, 0); code != http.StatusOK {
		t.Fatalf("PUT = %d", code)
	}
	resp := h.generate(context.Background(), t, "r-0001", "1", 5)
	if got := strings.Join(readEvents(t, resp.Body), " "); got != "token token token token token done" {
		t.Fatalf("events = %q, want five tokens then done", got)
	}
	resp.Body.Close()

	// hold the only batch position, then ask again
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	long := h.generate(ctx, t, "r-0001", "1", 1000)
	defer long.Body.Close()
	rej := h.generate(context.Background(), t, "r-0001", "1", 5)
	rej.Body.Close()
	if rej.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("second request = %d, want 429", rej.StatusCode)
	}
}

func TestRejectReasonFromSimPrefix(t *testing.T) {
	factory, _ := testutil.NewFactory(0, 4)
	a := New(testConfig(), "node-a", factory, slog.New(slog.NewTextHandler(io.Discard, nil)))
	idle := factory("r-0001") // 0 active, so the stats fallback would say kv_budget

	cases := []struct {
		label string
		err   error
		want  string
	}{
		{"max-active-prefix", api.Errf(api.ErrCapacity, "max_active: 4 sequences"), "max_active"},
		{"kv-prefix", api.Errf(api.ErrCapacity, "kv_budget: 9000 reserved + 5000 needed > 12288"), "kv_budget"},
		{"no-prefix", api.Errf(api.ErrCapacity, "replica r-0001 is stopped"), "kv_budget"},
		{"wrapped", errors.Join(errors.New("admit"), api.Errf(api.ErrCapacity, "max_active: 1 sequences")), "max_active"},
	}
	for _, c := range cases {
		if got := a.rejectReason(idle, c.err); got != c.want {
			t.Fatalf("%s: reason %q, want %q", c.label, got, c.want)
		}
	}
}
