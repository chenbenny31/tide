package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/gateway"
	"tide/internal/sse"
)

func TestParseArgs(t *testing.T) {
	o, err := parseArgs([]string{"-policy", "random", "--seed", "0", "-listen", ":9"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{Gateway: config.Gateway{Policy: api.PolicyLeastInflight, Seed: 42}}
	o.apply(&cfg)
	if cfg.Gateway.Policy != api.PolicyRandom || cfg.Gateway.Seed != 0 {
		t.Fatalf("after flags: %+v (an explicit -seed 0 must override 42)", cfg.Gateway)
	}

	o, _ = parseArgs(nil, io.Discard)
	cfg = config.Config{Gateway: config.Gateway{Policy: api.PolicyLeastInflight, Seed: 42}}
	o.apply(&cfg)
	if cfg.Gateway.Policy != api.PolicyLeastInflight || cfg.Gateway.Seed != 42 {
		t.Fatalf("without flags the config must be kept: %+v", cfg.Gateway)
	}

	for _, bad := range [][]string{{"-policy", "round_robin"}, {"-seed", "x"}, {"extra"}} {
		if _, err := parseArgs(bad, io.Discard); err == nil {
			t.Errorf("parseArgs(%q) accepted", bad)
		}
	}
}

// choices starts a gateway the way main does with the given flags, sends n
// identical requests one after another, and returns the replica each went to.
func choices(t *testing.T, agent string, n int, args ...string) []string {
	t.Helper()
	o, err := parseArgs(args, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{Gateway: config.Gateway{
		Policy: api.PolicyLeastInflight, Seed: 42,
		RequestDeadlineMs: 5000, UpstreamConnectTimeoutMs: 1000,
	}}
	o.apply(&cfg)
	g := gateway.New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	var reps []api.CatalogEntry
	for i := 1; i <= 4; i++ {
		reps = append(reps, api.CatalogEntry{ReplicaID: api.ReplicaIDFor(i), Addr: agent, Generation: 1})
	}
	g.UseStaticCatalog(api.CatalogResponse{Replicas: reps})
	srv := httptest.NewServer(g.Handler())
	defer srv.Close()

	out := make([]string, 0, n)
	for i := 0; i < n; i++ {
		body, _ := json.Marshal(api.GenerateRequest{RequestID: "s-" + strconv.Itoa(i), InputTokens: 10, OutputTokens: 1})
		resp, err := http.Post(srv.URL+api.PathGenerate, "application/json", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d", resp.StatusCode)
		}
		out = append(out, resp.Header.Get(api.HeaderReplica))
	}
	return out
}

// TestGatewaySeedFlag (§14, v1.2): the same -seed gives the same sequence of
// random choices for the same requests; a different seed gives a different one.
func TestGatewaySeedFlag(t *testing.T) {
	agent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sw, err := sse.NewWriter(w)
		if err != nil {
			return
		}
		sw.Send(api.EventToken, api.TokenEvent{Index: 0})
		sw.Send(api.EventDone, api.DoneEvent{Tokens: 1, ReplicaID: r.PathValue("replica_id")})
	}))
	defer agent.Close()
	addr := strings.TrimPrefix(agent.URL, "http://")

	const n = 40
	a := choices(t, addr, n, "-policy", "random", "-seed", "43")
	b := choices(t, addr, n, "-policy", "random", "-seed", "43")
	c := choices(t, addr, n, "-policy", "random", "-seed", "44")
	if strings.Join(a, ",") != strings.Join(b, ",") {
		t.Fatalf("same seed, different choices:\n%v\n%v", a, b)
	}
	if strings.Join(a, ",") == strings.Join(c, ",") {
		t.Fatalf("seeds 43 and 44 made identical choices: %v", a)
	}
}

func TestLoadCatalogExample(t *testing.T) {
	cat, err := loadCatalog("static-catalog.local.json")
	if err != nil {
		t.Fatal(err)
	}
	if len(cat.Replicas) != 2 || cat.Replicas[0].Addr != "agent-a:8201" {
		t.Fatalf("example catalog: %+v", cat)
	}
	bad := filepath.Join(t.TempDir(), "bad.json")
	os.WriteFile(bad, []byte(`{"replicas":[{"replica_id":"r-0001"}]}`), 0o644)
	if _, err := loadCatalog(bad); err == nil {
		t.Fatal("entry without addr accepted")
	}
}
