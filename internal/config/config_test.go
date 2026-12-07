package config

import (
	"strings"
	"testing"
	"time"
)

func TestLoadLocalAndAWS(t *testing.T) {
	for _, path := range []string{"../../config/tide.local.yaml", "../../config/tide.aws.yaml"} {
		cfg, err := Load(path)
		if err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		if len(cfg.Cluster.Schedulers) != 3 || len(cfg.Cluster.Nodes) != 2 {
			t.Fatalf("%s: got %d schedulers and %d nodes", path,
				len(cfg.Cluster.Schedulers), len(cfg.Cluster.Nodes))
		}
		if cfg.Scheduler.NodeLostAfter() != 6*time.Second {
			t.Fatalf("%s: node_lost_after = %v", path, cfg.Scheduler.NodeLostAfter())
		}
		if cfg.Scheduler.Raft.ElectionTimeoutMs != 1000 || cfg.Sim.PrefillMsPerToken != 0.06 {
			t.Fatalf("%s: raft or sim values not loaded", path)
		}
		if cfg.Gateway.Policy != "least_inflight" || cfg.Gateway.Seed != 42 {
			t.Fatalf("%s: gateway section not loaded", path)
		}
	}
}

func TestLocalAndAWSDifferOnlyInAddresses(t *testing.T) {
	local, err := Load("../../config/tide.local.yaml")
	if err != nil {
		t.Fatal(err)
	}
	aws, err := Load("../../config/tide.aws.yaml")
	if err != nil {
		t.Fatal(err)
	}
	same := aws.Scheduler == local.Scheduler && aws.Agent == local.Agent &&
		aws.Gateway == local.Gateway && aws.Sim == local.Sim && aws.Bench == local.Bench
	if !same {
		t.Fatal("tide.aws.yaml differs from tide.local.yaml outside cluster addresses")
	}
}

func TestRejectsUnknownKey(t *testing.T) {
	raw := `
cluster:
  schedulers: [{id: s1, http: "s1:8101", raft: "s1:9101"}]
scheduler:
  node_lost_after_msec: 6000
`
	_, err := Parse([]byte(raw))
	if err == nil || !strings.Contains(err.Error(), "node_lost_after_msec") {
		t.Fatalf("want unknown-key error, got %v", err)
	}
}

func TestRejectsDuplicateNode(t *testing.T) {
	raw := `
cluster:
  schedulers: [{id: s1, http: "s1:8101", raft: "s1:9101"}]
  nodes:
    - {id: node-a, http: "a:8201", slots: 2}
    - {id: node-a, http: "b:8202", slots: 2}
`
	if _, err := Parse([]byte(raw)); err == nil {
		t.Fatal("want duplicate node error")
	}
}

func TestLookupHelpers(t *testing.T) {
	cfg, err := Load("../../config/tide.local.yaml")
	if err != nil {
		t.Fatal(err)
	}
	s, ok := cfg.SchedulerByID("s2")
	if !ok || s.HTTP != "s2:8102" || s.Raft != "s2:9102" {
		t.Fatalf("SchedulerByID(s2) = %+v, %v", s, ok)
	}
	n, ok := cfg.NodeByID("node-b")
	if !ok || n.HTTP != "agent-b:8202" || n.Slots != 2 {
		t.Fatalf("NodeByID(node-b) = %+v, %v", n, ok)
	}
	if _, ok := cfg.NodeByID("node-z"); ok {
		t.Fatal("NodeByID(node-z) should be missing")
	}
}
