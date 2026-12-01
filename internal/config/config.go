// Package config loads the TIDE config file (design doc v1.1, section 4).
// The struct tree mirrors the YAML exactly; unknown keys are rejected.
package config

import (
	"bytes"
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Cluster   Cluster   `yaml:"cluster"`
	Scheduler Scheduler `yaml:"scheduler"`
	Agent     Agent     `yaml:"agent"`
	Gateway   Gateway   `yaml:"gateway"`
	Sim       Sim       `yaml:"sim"`
	Bench     Bench     `yaml:"bench"`
}

// ---------- cluster ----------

type Cluster struct {
	Schedulers []SchedulerEntry `yaml:"schedulers"`
	Nodes      []NodeEntry      `yaml:"nodes"`
	Gateway    GatewayEntry     `yaml:"gateway"`
}

type SchedulerEntry struct {
	ID   string `yaml:"id"`
	HTTP string `yaml:"http"` // host:port
	Raft string `yaml:"raft"` // host:port
}

type NodeEntry struct {
	ID    string `yaml:"id"`
	HTTP  string `yaml:"http"` // host:port
	Slots int    `yaml:"slots"`
}

type GatewayEntry struct {
	HTTP string `yaml:"http"`
}

// ---------- scheduler ----------

type Scheduler struct {
	DataDir                string `yaml:"data_dir"`
	NodeLostAfterMs        int    `yaml:"node_lost_after_ms"`
	DetectorIntervalMs     int    `yaml:"detector_interval_ms"`
	ReconcileIntervalMs    int    `yaml:"reconcile_interval_ms"`
	DispatchTimeoutMs      int    `yaml:"dispatch_timeout_ms"`
	DispatchRetryBackoffMs int    `yaml:"dispatch_retry_backoff_ms"`
	DispatchMaxAttempts    int    `yaml:"dispatch_max_attempts"`
	ApplyTimeoutMs         int    `yaml:"apply_timeout_ms"`
	ReadyMissingHeartbeats int    `yaml:"ready_missing_heartbeats"`
	Raft                   Raft   `yaml:"raft"`
}

type Raft struct {
	HeartbeatTimeoutMs   int `yaml:"heartbeat_timeout_ms"`
	ElectionTimeoutMs    int `yaml:"election_timeout_ms"`
	LeaderLeaseTimeoutMs int `yaml:"leader_lease_timeout_ms"`
	CommitTimeoutMs      int `yaml:"commit_timeout_ms"`
	SnapshotIntervalS    int `yaml:"snapshot_interval_s"`
	SnapshotThreshold    int `yaml:"snapshot_threshold"`
	RetainSnapshots      int `yaml:"retain_snapshots"`
}

func (s Scheduler) NodeLostAfter() time.Duration     { return ms(s.NodeLostAfterMs) }
func (s Scheduler) DetectorInterval() time.Duration  { return ms(s.DetectorIntervalMs) }
func (s Scheduler) ReconcileInterval() time.Duration { return ms(s.ReconcileIntervalMs) }
func (s Scheduler) DispatchTimeout() time.Duration   { return ms(s.DispatchTimeoutMs) }
func (s Scheduler) DispatchRetryBackoff() time.Duration {
	return ms(s.DispatchRetryBackoffMs)
}
func (s Scheduler) ApplyTimeout() time.Duration { return ms(s.ApplyTimeoutMs) }

func (r Raft) HeartbeatTimeout() time.Duration   { return ms(r.HeartbeatTimeoutMs) }
func (r Raft) ElectionTimeout() time.Duration    { return ms(r.ElectionTimeoutMs) }
func (r Raft) LeaderLeaseTimeout() time.Duration { return ms(r.LeaderLeaseTimeoutMs) }
func (r Raft) CommitTimeout() time.Duration      { return ms(r.CommitTimeoutMs) }
func (r Raft) SnapshotInterval() time.Duration {
	return time.Duration(r.SnapshotIntervalS) * time.Second
}

// ---------- agent ----------

type Agent struct {
	HeartbeatIntervalMs int `yaml:"heartbeat_interval_ms"`
	ReplicaStartMs      int `yaml:"replica_start_ms"` // simulated model load time
}

func (a Agent) HeartbeatInterval() time.Duration { return ms(a.HeartbeatIntervalMs) }
func (a Agent) ReplicaStart() time.Duration      { return ms(a.ReplicaStartMs) }

// ---------- gateway ----------

type Gateway struct {
	Policy                   string `yaml:"policy"` // api.PolicyRandom | api.PolicyLeastInflight
	Seed                     int64  `yaml:"seed"`
	CatalogRefreshMs         int    `yaml:"catalog_refresh_ms"`
	CatalogMaxStalenessMs    int    `yaml:"catalog_max_staleness_ms"`
	RequestDeadlineMs        int    `yaml:"request_deadline_ms"`
	UpstreamConnectTimeoutMs int    `yaml:"upstream_connect_timeout_ms"`
}

func (g Gateway) CatalogRefresh() time.Duration      { return ms(g.CatalogRefreshMs) }
func (g Gateway) CatalogMaxStaleness() time.Duration { return ms(g.CatalogMaxStalenessMs) }
func (g Gateway) RequestDeadline() time.Duration     { return ms(g.RequestDeadlineMs) }
func (g Gateway) UpstreamConnectTimeout() time.Duration {
	return ms(g.UpstreamConnectTimeoutMs)
}

// ---------- sim ----------

type Sim struct {
	PrefillMsPerToken float64 `yaml:"prefill_ms_per_token"` // a
	DecodeBaseMs      float64 `yaml:"decode_base_ms"`       // b0
	DecodeMsPerSeq    float64 `yaml:"decode_ms_per_seq"`    // b1
	MaxActiveSeqs     int     `yaml:"max_active_seqs"`
	KVBudgetTokens    int     `yaml:"kv_budget_tokens"`
	MaxNewTokens      int     `yaml:"max_new_tokens"` // M
	TimeScale         float64 `yaml:"time_scale"`     // tests may set 0.01
}

// ---------- bench ----------

type Bench struct {
	TraceWindow    string  `yaml:"trace_window"`
	WarmupRequests int     `yaml:"warmup_requests"`
	DrainTimeoutS  int     `yaml:"drain_timeout_s"`
	RateE1         float64 `yaml:"rate_e1"` // [pilot]
}

func (b Bench) DrainTimeout() time.Duration { return time.Duration(b.DrainTimeoutS) * time.Second }

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

// ---------- loading ----------

// Load reads path, rejects unknown keys and checks the cluster section.
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	return Parse(raw)
}

// Parse decodes YAML bytes the same way Load does.
func Parse(raw []byte) (Config, error) {
	var cfg Config
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&cfg); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("config: %w", err)
	}
	return cfg, nil
}

// SPEC-GAP(§4): the doc lists no validation rules beyond unknown keys.
// We only check what would make the cluster unusable: missing or duplicate ids
// and non-positive slots.
func (c Config) validate() error {
	if len(c.Cluster.Schedulers) == 0 {
		return fmt.Errorf("cluster.schedulers is empty")
	}
	seen := map[string]bool{}
	for _, s := range c.Cluster.Schedulers {
		if s.ID == "" || s.HTTP == "" {
			return fmt.Errorf("scheduler entry needs id and http: %+v", s)
		}
		if seen[s.ID] {
			return fmt.Errorf("duplicate scheduler id %q", s.ID)
		}
		seen[s.ID] = true
	}
	seen = map[string]bool{}
	for _, n := range c.Cluster.Nodes {
		if n.ID == "" || n.HTTP == "" {
			return fmt.Errorf("node entry needs id and http: %+v", n)
		}
		if n.Slots < 1 {
			return fmt.Errorf("node %q has slots %d, want >= 1", n.ID, n.Slots)
		}
		if seen[n.ID] {
			return fmt.Errorf("duplicate node id %q", n.ID)
		}
		seen[n.ID] = true
	}
	return nil
}

// SchedulerByID returns the cluster entry for scheduler id.
func (c Config) SchedulerByID(id string) (SchedulerEntry, bool) {
	for _, s := range c.Cluster.Schedulers {
		if s.ID == id {
			return s, true
		}
	}
	return SchedulerEntry{}, false
}

// NodeByID returns the cluster entry for node id.
func (c Config) NodeByID(id string) (NodeEntry, bool) {
	for _, n := range c.Cluster.Nodes {
		if n.ID == id {
			return n, true
		}
	}
	return NodeEntry{}, false
}
