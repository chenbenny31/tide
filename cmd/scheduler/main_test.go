package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"tide/internal/api"
	"tide/internal/config"
)

func TestParseArgs(t *testing.T) {
	o, err := parseArgs([]string{"-config", "x.yaml", "--id", "s2", "-log-level", "debug"}, io.Discard)
	if err != nil || o.config != "x.yaml" || o.id != "s2" || o.logLevel != "debug" {
		t.Fatalf("parseArgs = %+v, %v", o, err)
	}
	for _, bad := range [][]string{nil, {"-id", ""}, {"-id", "s1", "extra"}, {"-nope"}} {
		if _, err := parseArgs(bad, io.Discard); err == nil {
			t.Errorf("parseArgs(%q) accepted", bad)
		}
	}
}

func TestRunRejectsUnknownID(t *testing.T) {
	err := run([]string{"-config", "../../config/tide.local.yaml", "-id", "s9"}, io.Discard)
	if err == nil {
		t.Fatal("unknown scheduler id accepted")
	}
}

func freePort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// TestThreeSchedulersElectAndServe starts three schedulers the way main does, on
// loopback with real TCP Raft, and checks the M2 basics: one leader, followers
// answer 421 with its address, set_desired commits, and SIGTERM-style shutdown
// returns cleanly.
func TestThreeSchedulersElectAndServe(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 3-node Raft cluster")
	}
	var cfg config.Config
	for i := 1; i <= 3; i++ {
		cfg.Cluster.Schedulers = append(cfg.Cluster.Schedulers, config.SchedulerEntry{
			ID: fmt.Sprintf("s%d", i), HTTP: freePort(t), Raft: freePort(t),
		})
	}
	cfg.Scheduler = config.Scheduler{
		DataDir: t.TempDir(), NodeLostAfterMs: 6000, DetectorIntervalMs: 1000,
		ReconcileIntervalMs: 500, DispatchTimeoutMs: 1000, DispatchRetryBackoffMs: 200,
		DispatchMaxAttempts: 3, ApplyTimeoutMs: 2000, ReadyMissingHeartbeats: 2,
		Raft: config.Raft{HeartbeatTimeoutMs: 500, ElectionTimeoutMs: 500,
			LeaderLeaseTimeoutMs: 250, CommitTimeoutMs: 50, SnapshotIntervalS: 30,
			SnapshotThreshold: 1024, RetainSnapshots: 2},
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 3)
	for _, s := range cfg.Cluster.Schedulers {
		go func(s config.SchedulerEntry) { done <- serve(ctx, cfg, s, s.HTTP, "error") }(s)
	}
	defer func() {
		cancel()
		for range cfg.Cluster.Schedulers {
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("serve returned %v on shutdown", err)
				}
			case <-time.After(10 * time.Second):
				t.Error("a scheduler did not stop within 10 s")
			}
		}
	}()

	client := &http.Client{Timeout: time.Second}
	state := func(addr string) (api.StateResponse, bool) {
		var st api.StateResponse
		resp, err := client.Get("http://" + addr + api.PathState)
		if err != nil {
			return st, false
		}
		defer resp.Body.Close()
		return st, resp.StatusCode == 200 && json.NewDecoder(resp.Body).Decode(&st) == nil
	}

	var leader, follower string
	deadline := time.Now().Add(15 * time.Second)
	for leader == "" || follower == "" {
		if time.Now().After(deadline) {
			t.Fatal("no leader within 15 s")
		}
		time.Sleep(50 * time.Millisecond)
		leader, follower = "", ""
		for _, s := range cfg.Cluster.Schedulers {
			st, ok := state(s.HTTP)
			switch {
			case ok && st.Raft.Role == "leader":
				leader = s.HTTP
			case ok && st.Raft.Role == "follower" && st.Raft.LeaderHTTP != "":
				follower = s.HTTP
			}
		}
	}

	// A follower redirects leader-only calls to the leader.
	resp, err := client.Get("http://" + follower + api.PathCatalog)
	if err != nil {
		t.Fatal(err)
	}
	var eb api.ErrorBody
	json.NewDecoder(resp.Body).Decode(&eb)
	resp.Body.Close()
	if resp.StatusCode != http.StatusMisdirectedRequest || eb.LeaderHTTP != leader {
		t.Fatalf("follower catalog: %d %+v, want 421 pointing at %s", resp.StatusCode, eb, leader)
	}

	// set_desired commits through Raft and reaches every scheduler.
	body, _ := json.Marshal(api.SetDesiredRequest{Replicas: 2})
	resp, err = client.Post("http://"+leader+api.PathDesired, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("POST /v1/desired: status %d", resp.StatusCode)
	}
	deadline = time.Now().Add(5 * time.Second)
	for _, s := range cfg.Cluster.Schedulers {
		for {
			st, ok := state(s.HTTP)
			if ok && st.State.Desired == 2 && len(st.State.Replicas) == 2 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s never applied desired=2: %+v", s.ID, st.State)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
}
