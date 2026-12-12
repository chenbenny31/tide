# TIDE — Proposal & Locked Design v1.2

Dec 7, 2026 · @Siyue Chen

## 0. Status and change control

This doc is the single source of truth for TIDE. It replaces v1.0 and freezes every contract between workstreams, so each member can hand their sections to an AI coding tool, build in parallel, and integrate on fixed dates (§15).

**Version:** v1.2 (Dec 7), on top of v1.1 (Nov 16, locked at M0). The v1.2 changes below record what `ws3/bench-deploy` and `ws4/data-path` built.

- [ ] Siyue Chen approves v1.2
- [ ] Jingyu Zhang approves v1.2
- [ ] Tian Lu approves v1.2
- [ ] Jian Zhang approves v1.2

**Frozen after lock:** the `internal/api` package (§5), HTTP paths and status codes, Raft command semantics (§6), config keys (§4), SSE wire format (§10), result CSV columns (§11), metric names (§13), experiment parameters (§12).

**Change rules**

1. A frozen item changes only through a PR titled `design: <change>` that edits this doc and the code together. Every owner whose package is affected must approve.
2. Inside your own packages, you decide freely. Never edit another workstream's package; open an issue for its owner.
3. Spec gap found while coding: choose the more conservative behavior, leave `// SPEC-GAP(§N): <question>` in code, and post it in the team chat. Gaps are resolved in the doc every Friday.
4. AI tools follow the same rules. The prompt template in §16 enforces them.

**What every AI session gets:** §0, §3, §4, §5 and §6 (shared context), plus your workstream's own sections and its §14 entry.

**Changes in v1.2 (Dec 7)**

WS3 and WS4 built their branches before v1.1 was in the repo. Where their code differs from v1.1 and the difference does not change a conclusion, v1.2 adopts the code instead of asking for a rewrite. Sections changed: §4, §11, §12 and §15.

- **Trace window.** `data/window.csv` is WS3's window from `scripts/make_window.py --search` (§11), not the Nov 16 window. The offline model was re-run on it: the pilot still picks r = 0.125 and every conclusion holds; the numbers in §12 are updated.
- **M1 check.** The full-window replay at r = 0.125 with `random` and seed 42 is compared with 14.0% (was 17.1%).
- **Result CSV and analysis.** WS3's 16 columns and its `ok` / `rejected` / `failed` outcome plus `error_code` replace the v1.1 schema. Run labels live in `.meta.json`. Goodput divides by the span of scheduled send times. Gap failures are counted by error code (§11).
- **Layout and flags.** The repository follows the merged branches (§4): `scripts/`, `analysis/`, `deploy/`, `Dockerfile` and `compose.yaml` at the root. Binaries use Go's `flag` package, so `-config` and `--config` both work; the table in §4 lists every flag.
- **`obs`.** `obs.NewLogger(w, role, id, level)`, `obs.NewRegistry()`, `obs.AdminMux(reg)`, `obs.Serve(ctx, addr, h)`.
- **`sim` capacity errors** start with `max_active:` or `kv_budget:`; the agent reads the prefix for `tide_agent_admission_rejects_total{reason}`.

Open items for the Friday sync:

1. Resolved (PR #6): `cmd/gateway` has `-seed`, overriding `gateway.seed`.
2. Resolved (Dec 10, issue #10): E3 replays the requests scheduled in the first 240 s, which is `-limit 172` at r = 0.125. `scripts/run_matrix.sh` computes the count from `E3_LIMIT_S`, so `cmd/replay` needs no `--limit-s` flag.
3. Resolved (Dec 9): `analysis/model.py` is in the repo, and `analysis/predict.py` writes `analysis/predictions.json` from it.
4. Resolved (PR #5, PR #7): WS2's store, checker and fault script are merged, and `cmd/scheduler` runs on `raftstore`.

**Changes from v1.0 (in v1.1)**

Every change below comes from running the offline model `analysis/model.py` (new, §12) on the real trace window. The numbers behind each one are in §12, "Predicted results".

- **Pilot grid lowered.** The grid is now {0.0625, 0.125, 0.25, 0.5, 1} and the rule is "429 rate closest to 20%". With the old grid, even the lowest rate (0.25) gives about 40% rejections, so the old rule had no answer.
- **E1 headline metric is the 429 rate.** The simulated replica has no queue, so load shows up as rejections; TTFT p95 is the same under both policies (about 265 ms, set by the longest prompts). Fig 1 now plots the 429 rate; TTFT stays in the table.
- **Gateway seed changes per repetition.** New flag `--seed`; run scripts pass `42 + rep`. With one fixed seed, `random` makes the same choices in every repetition and the min–max range means nothing.
- **E2 runs at two rates,** `2 × r_E1` and `8 × r_E1` (12 runs). At `2 × r_E1` four replicas serve almost all of the offered load, so goodput cannot double; the saturating rate is the one that measures capacity.
- **E3 runs at `r_E1`** (was `r_E1 / 4`, about one request every 6 s, too few to count failures). The agent kill runs under both policies (9 runs): `least_inflight` keeps choosing the dead replica because its in-flight count stays at 0. New measure "gap failures". The replica-recovery sanity bound is corrected to 6–9.5 s.
- **Trace window is done.** `bench/prep_trace.py`, `data/window.csv` and `data/window_meta.json` ship with this doc (replaced in v1.2); §11 records the facts and removes two ambiguities (row index, timestamp format).
- **Sim admission clarified** (§9): the live count includes the sequences of the iteration in progress.
- **Dates re-planned** for a Dec 14 final: M0 Nov 18, M1 Nov 23, M2 Dec 1, M3 Dec 5, M4 Dec 10. Total runs: 27.

**Changes from v0.5 (already in v1.0)**

- Azure Conversation 2023 is the only trace. Alibaba Qwen moves to stretch.
- Removed: the ±30% decode-cost sensitivity run, slow-consumer buffering, and persisting the agent's seen generation across restarts.
- Least-queue becomes `least_inflight`: the single gateway counts its own in-flight requests per replica, so no load sampling.
- ReleaseBinding is returned in the heartbeat response instead of being a separate call.
- Added: AWS deployment and observability, owned by Tian. Added: the Part 0 proposal answers (§1).
- Scale-down is out of scope. The trace's real output length travels in the request as a simulation-only field.

## 1. Proposal (HW7 Part 0)

TIDE is a Raft-replicated control plane that places simulated LLM inference replicas on nodes, plus a gateway that routes real trace traffic to them. We measure how routing, replica count and control-plane failures change what users see.

**Team:** Siyue Chen, Jingyu Zhang, Tian Lu, Jian Zhang. Ownership is in §14.

### What problem are we solving, and why does it matter?

Teams that serve LLMs run many model replicas on scarce GPU slots. Service quality depends on two systems: the gateway that routes each request, and the control plane that decides where replicas run and recovers them after failures. Our stakeholder is the inference platform team, and through them the application teams that call the API. They need answers to three questions:

1. **Routing:** under real bursty arrivals, does load-aware routing reject fewer requests than random routing, and what does it do to time-to-first-token (TTFT)? Does the answer change while a node is dead?
2. **Scaling:** does doubling replicas from 2 to 4 double capacity, and how many rejections do the two extra slots remove under a moderate overload?
3. **Recovery:** after the control-plane leader or a node dies, how long until routing and replicas recover, how many requests fail, and do the safety rules still hold (no slot double-booked, no traffic to a superseded replica)?

GPU time is the dominant cost of LLM serving, so these answers decide how many GPUs a team must buy and how much capacity a failure costs. We replace GPUs with a fixed cost-model simulator, so the whole study runs on seven t3.small instances, about $0.15 per hour.

### How will we evaluate and observe the service?

Three experiments replay the Azure LLM Inference 2023 conversation trace (§12): E1 compares random and least-inflight routing, E2 compares 2 and 4 replicas at two arrival rates, and E3 kills the Raft leader or a node agent. Each configuration runs three times with a different gateway seed; we report the median and the range. An offline model of the data path (`analysis/model.py`) predicts every result before the run, and a measurement far from its prediction is investigated before it is reported.

- **User-facing metrics** come from a per-request CSV written by the replayer: TTFT, inter-token latency (ITL), success, 429 and 503 rates, and goodput.
- **System metrics:** every process exposes Prometheus `/metrics`, scraped every second (leader, term, ready replicas, active sequences, KV tokens reserved, in-flight requests).
- **Logs:** structured JSON logs from every process, collected in CloudWatch Logs.
- **Correctness:** a checker polls all three schedulers every 100 ms, records role and term timelines, and evaluates the state-machine invariants on every snapshot.

### How is TIDE a distributed system?

TIDE runs as seven processes on seven EC2 instances: three schedulers, one gateway, two node agents and one load generator. The schedulers form a Raft cluster that replicates placement state, elects a leader and survives the loss of one member. Agents send heartbeats; the leader detects failed nodes and moves their replicas elsewhere. A per-replica generation number fences off stale commands and stale routes. The gateway reads the replica catalog with bounded staleness, and every component handles partial failure explicitly.

### How does it connect to course concepts?

| Course concept | Where it appears in TIDE | How we measure it |
| --- | --- | --- |
| Consensus and leader election | Three-node Raft scheduler (hashicorp/raft) | E3 leader kill: catalog recovery time |
| Replicated state machine | Placement commands applied in log order by every scheduler | Invariant checker on all three replicas |
| Consistency and CAP | Leader-only linearizable catalog read; no placement without quorum (choosing C over A) | E3 503 window while no leader exists |
| Failure detection | 2 s heartbeats; a node is lost after 6 s of silence | E3 node kill: time to re-place the replica |
| Fencing tokens | Replica generation checked by the agent on every command and request | Stale-generation rejects in logs and metrics |
| Load balancing | Random vs least-inflight routing | E1 429 rate and goodput; E3 failures while a node is dead |
| Backpressure | Bounded admission per replica; 429 instead of an unbounded queue | 429 rate in E1 and E2 |
| Horizontal scaling | Desired replicas 2 vs 4 | E2 goodput |
| Observability | Prometheus metrics, CloudWatch logs, checker timeline | Every experiment |
| Cloud deployment and cost | Terraform on EC2; a simulated GPU instead of real GPUs | Cost per run hour |

## 2. Scope

Anything not listed under In scope is out. Stretch items start only after M4 is green.

**In scope**

- One model type; each replica takes one slot; 2 nodes × 2 slots; 2 or 4 replicas.
- Three schedulers on hashicorp/raft; placement, heartbeats, node-loss re-placement, generation fencing.
- One gateway; two routing policies (`random`, `least_inflight`); SSE streaming; 60 s deadline.
- A simulated replica with continuous batching, a fixed cost model and a KV-token budget.
- One trace (Azure Conversation 2023), one 400-request window, open-loop replay.
- E1, E2, E3 as written in §12, three repetitions each (27 runs).
- An offline model of the data path, `analysis/model.py`, that predicts every experiment from the same window.
- Local docker compose for development; AWS EC2 via Terraform for the final runs.

**Out of scope**

- Training jobs, DRF or quotas, gang scheduling, preemption.
- Request-level replication, re-routing or resuming an in-flight request, multiple gateways.
- Prefix-affinity routing, chunked prefill, prefix cache, autoscaling, scale-down.
- Real vLLM, real GPUs, real model weights.
- Persisting agent state across agent restarts; dashboards.
- Health checks, retries or outlier ejection in the gateway. E3 measures what happens without them.

**Stretch (only after M4)**

- Replay the Alibaba Qwen trace as a second workload for E1.
- Decode cost ×0.7 and ×1.3 sensitivity check for E1.
- Scale-down via `SetDesired` to a smaller number.

## 3. Architecture

Seven processes, one per EC2 instance on AWS and one per container locally. Raft is on the control path only; no token or request ever goes through Raft.

&#91;embedded content: TIDE processes and calls · 7 processes\]

Only the leader serves the catalog, takes heartbeats and dispatches bindings; the checker on the bench host also polls all three schedulers every 100 ms.

| Process | Binary | Local (compose) | AWS private IP | Ports | Owner |
| --- | --- | --- | --- | --- | --- |
| Scheduler s1 | `cmd/scheduler --id s1` | `s1` | 10.42.1.11 | HTTP 8101, Raft 9101 | Siyue (logic), Jingyu (Raft) |
| Scheduler s2 | `cmd/scheduler --id s2` | `s2` | 10.42.1.12 | HTTP 8102, Raft 9102 | same |
| Scheduler s3 | `cmd/scheduler --id s3` | `s3` | 10.42.1.13 | HTTP 8103, Raft 9103 | same |
| Agent node-a | `cmd/agent --id node-a` | `agent-a` | 10.42.1.21 | HTTP 8201 | Siyue (agent), Jian (sim engine) |
| Agent node-b | `cmd/agent --id node-b` | `agent-b` | 10.42.1.22 | HTTP 8202 | same |
| Gateway | `cmd/gateway` | `gateway` | 10.42.1.30 | HTTP 8080 | Jian |
| Bench host | `cmd/replay`, `cmd/checker`, Prometheus | host machine | 10.42.1.40 | Prometheus 9090 | Tian (replay, Prometheus), Jingyu (checker) |

**Calls between processes** (all HTTP/JSON except Raft)

1. Replayer → gateway: `POST /v1/generate`, answered as an SSE stream.
2. Gateway → scheduler leader: `GET /v1/catalog` every 500 ms (linearizable read).
3. Gateway → agent: `POST /v1/replicas/{replica_id}/generate` with the replica's generation in a header; SSE back.
4. Agent → scheduler leader: `POST /v1/heartbeat` every 2 s. The response lists replicas the agent must stop.
5. Scheduler leader → agent: `PUT /v1/replicas/{replica_id}` (apply binding). When it returns 200, the leader commits `mark_ready`.
6. Scheduler ↔ scheduler: Raft log replication over TCP.
7. Operator script → scheduler leader: `POST /v1/desired`.
8. Checker → all schedulers: `GET /v1/state` and `GET /v1/catalog` every 100 ms.

A follower that receives a leader-only call answers `421` with the leader's HTTP address; every client follows it once, then falls back to trying the next scheduler in config order.

## 4. Repository, conventions and config

One Go module named `tide`. Each package has exactly one owning workstream; only `internal/api` and `internal/config` are shared, and both are merged at M0 before anyone else starts coding against them.

```text
tide/
  go.mod, go.sum            module tide, go 1.22
  DESIGN.md                 this doc
  Dockerfile                one image for every process (WS3)
  compose.yaml              the 7-process laptop stack plus Prometheus (WS3)
  config/
    tide.local.yaml         compose hostnames
    tide.aws.yaml           10.42.1.x addresses
  cmd/
    scheduler/              WS1  flag parsing and wiring only (waits for a WS2 store)
    agent/                  WS1
    gateway/                WS4
    replay/                 WS3
    fakegw/                 WS3  stand-in gateway for smoke tests
    checker/                WS2  (not started)
  internal/
    api/                    FROZEN contract (section 5), WS1
    config/                 YAML loader, WS1
    state/                  WS2  pure state machine + invariants (section 6) (not started)
    raftstore/              WS2  api.Store on hashicorp/raft (not started)
    memstore/               WS2  api.Store without Raft (not started)
    scheduler/              WS1  placement, reconciler, failure detector, HTTP (section 7)
    agent/                  WS1  agent HTTP, replica registry, heartbeats (section 8)
    sim/                    WS4  simulated replica engine (section 9)
    sse/                    WS4  SSE writer and reader (section 10)
    gateway/                WS4  catalog cache, router, proxy (section 10)
    obs/                    WS3  logger and metrics helpers (section 13)
    replay/                 WS3  open-loop replayer (section 11)
  scripts/                  WS3  make_window.py, run_matrix.sh; WS2 fault.sh
  analysis/                 WS3  summarize.py, figures.py, predictions.json, model.py (section 12)
  deploy/                   WS3  prometheus/, aws/terraform/, aws/tidectl.sh, aws/push_image.sh
  data/                     WS3  window.csv (committed)
  docs/                     ws3.md
```

**Conventions (apply to every package)**

- Go 1.22. Dependencies are pinned: `github.com/hashicorp/raft v1.7.1`, `github.com/hashicorp/raft-boltdb/v2 v2.3.0`, `github.com/prometheus/client_golang v1.20.5`, `gopkg.in/yaml.v3 v3.0.1`. No other third-party Go dependency without a `design:` PR.
- HTTP uses the standard library with Go 1.22 method patterns (`mux.HandleFunc("POST /v1/desired", h)`). No web framework.
- Every error response is JSON `api.ErrorBody` with the status code given in this doc.
- Logging uses `log/slog` JSON through `obs.NewLogger(w, role, id, level)`, which puts `role` and `id` on every line with UTC RFC 3339 times. Metrics use the names in section 13 and register on `obs.NewRegistry()`.
- Every binary uses Go's `flag` package, so `-x` and `--x` both work, and takes `-config <path>` (default `config/tide.local.yaml`):

  | Binary | Flags |
  | --- | --- |
  | `scheduler` | `-config`, `-id`, `-log-level` |
  | `agent` | `-config`, `-node`, `-listen`, `-log-level` |
  | `gateway` | `-config`, `-policy`, `-seed` (to add, open item 1), `-static-catalog`, `-listen`, `-log-level` |
  | `replay` | see section 11 |
  | `fakegw` | `-addr`, `-replicas`, `-policy` |
- Durations in config are integers whose key ends in `_ms` or `_s`; convert to `time.Duration` at load.
- `go test -race ./...` runs in GitHub Actions on every PR and must pass. Each package ships the acceptance tests named in section 14.
- Branches are `ws1/<topic>` … `ws4/<topic>`; the package owner reviews PRs to their package.
- Python 3 is allowed only under `scripts/` and `analysis/` (`analysis/figures.py` needs matplotlib; the rest is standard library).

**Config file** (keys frozen; values tagged `[pilot]` are set once at M3 and then frozen)

```yaml
# config/tide.local.yaml
cluster:
  schedulers:
    - {id: s1, http: "s1:8101", raft: "s1:9101"}
    - {id: s2, http: "s2:8102", raft: "s2:9102"}
    - {id: s3, http: "s3:8103", raft: "s3:9103"}
  nodes:
    - {id: node-a, http: "agent-a:8201", slots: 2}
    - {id: node-b, http: "agent-b:8202", slots: 2}
  gateway: {http: "gateway:8080"}
scheduler:
  data_dir: "/data/raft"            # wiped before every fresh-cluster run
  node_lost_after_ms: 6000
  detector_interval_ms: 1000
  reconcile_interval_ms: 500
  dispatch_timeout_ms: 10000
  dispatch_retry_backoff_ms: 1000
  dispatch_max_attempts: 3
  apply_timeout_ms: 5000
  ready_missing_heartbeats: 2       # see section 7, heartbeat handler
  raft:
    heartbeat_timeout_ms: 1000
    election_timeout_ms: 1000
    leader_lease_timeout_ms: 500
    commit_timeout_ms: 50
    snapshot_interval_s: 30
    snapshot_threshold: 1024
    retain_snapshots: 2
agent:
  heartbeat_interval_ms: 2000
  replica_start_ms: 2000            # simulated model load time
gateway:
  policy: least_inflight            # random | least_inflight
  seed: 42                          # base seed; run scripts start the gateway with --seed $((42 + rep))
  catalog_refresh_ms: 500
  catalog_max_staleness_ms: 2000
  request_deadline_ms: 60000
  upstream_connect_timeout_ms: 2000
sim:
  prefill_ms_per_token: 0.06        # a
  decode_base_ms: 20                # b0
  decode_ms_per_seq: 2              # b1
  max_active_seqs: 4
  kv_budget_tokens: 12288
  max_new_tokens: 1024              # M
  time_scale: 1.0                   # tests may set 0.01
bench:
  trace_window: "data/window.csv"
  warmup_requests: 50
  drain_timeout_s: 60
  rate_e1: 0                        # [pilot]
```

`internal/config` mirrors this tree exactly (`Config.Scheduler.Raft.ElectionTimeoutMs`, and so on), exposes `Load(path string) (Config, error)`, rejects unknown keys, and offers helpers such as `cfg.SchedulerByID(id)` and `cfg.NodeByID(id)`. `tide.aws.yaml` differs only in addresses.

Each top-level section is its own named type: `config.Cluster`, `config.Scheduler` (with `config.Raft`), `config.Agent`, `config.Gateway`, `config.Sim`, `config.Bench`. Packages take only the section they need (for example `sim.NewFactory(cfg.Sim)`).

## 5. Frozen contract: `internal/api`

This file is the contract every workstream compiles against. Siyue commits it verbatim at M0; after that it changes only through a `design:` PR. Every other package imports it, and none redefines these types.

```go
// Package api is TIDE's frozen cross-workstream contract (design doc v1.1, section 5).
// Change it only through a `design:` PR approved by all affected owners.
package api

import (
	"context"
	"errors"
	"fmt"
)

// ---------- HTTP paths and headers ----------

const (
	// Scheduler
	PathDesired   = "/v1/desired"   // POST, leader only
	PathCatalog   = "/v1/catalog"   // GET, leader only, linearizable
	PathHeartbeat = "/v1/heartbeat" // POST, leader only
	PathState     = "/v1/state"     // GET, any scheduler, local applied state

	// Agent
	PathReplicas        = "/v1/replicas"                       // GET, list
	PathReplica         = "/v1/replicas/{replica_id}"          // PUT, apply binding
	PathReplicaGenerate = "/v1/replicas/{replica_id}/generate" // POST, SSE

	// Gateway
	PathGenerate = "/v1/generate" // POST, SSE

	// Every process
	PathHealth  = "/healthz"
	PathMetrics = "/metrics"

	HeaderGeneration = "X-Tide-Generation" // gateway -> agent, decimal uint64
	HeaderReplica    = "X-Tide-Replica"    // gateway -> client on HTTP 200
	HeaderRequestID  = "X-Tide-Request-ID" // propagated on every hop
)

// Routing policies (gateway.policy in config).
const (
	PolicyRandom        = "random"
	PolicyLeastInflight = "least_inflight"
)

// ---------- Errors ----------

type ErrorCode string

const (
	ErrBadRequest           ErrorCode = "bad_request"
	ErrNotLeader            ErrorCode = "not_leader"
	ErrNoQuorum             ErrorCode = "no_quorum"
	ErrUnknownNode          ErrorCode = "unknown_node"
	ErrUnknownReplica       ErrorCode = "unknown_replica"
	ErrNodeNotAlive         ErrorCode = "node_not_alive"
	ErrSlotOutOfRange       ErrorCode = "slot_out_of_range"
	ErrSlotTaken            ErrorCode = "slot_taken"
	ErrBadState             ErrorCode = "bad_state"
	ErrStaleGeneration      ErrorCode = "stale_generation"
	ErrScaleDownUnsupported ErrorCode = "scale_down_unsupported"
	ErrCapacity             ErrorCode = "capacity"
	ErrCatalogUnavailable   ErrorCode = "catalog_unavailable"
	ErrNoReadyReplica       ErrorCode = "no_ready_replica"
	ErrUpstreamUnreachable  ErrorCode = "upstream_unreachable"
	ErrDeadlineExceeded     ErrorCode = "deadline_exceeded"
	ErrStreamBroken         ErrorCode = "stream_broken"
)

// ErrorBody is the JSON body of every non-2xx response.
type ErrorBody struct {
	Code       ErrorCode `json:"code"`
	Message    string    `json:"message"`
	LeaderHTTP string    `json:"leader_http,omitempty"` // set with HTTP 421 when known
}

// Error is the Go error type used across packages.
type Error struct {
	Code    ErrorCode
	Message string
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

func Errf(code ErrorCode, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// CodeOf returns the code of err if it is or wraps *Error, otherwise "".
func CodeOf(err error) ErrorCode {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return ""
}

// ---------- Replicated cluster state (owned by the state machine, section 6) ----------

type NodeStatus string

const (
	NodeAlive NodeStatus = "alive"
	NodeLost  NodeStatus = "lost"
)

type ReplicaStatus string

const (
	ReplicaPending  ReplicaStatus = "pending"
	ReplicaAssigned ReplicaStatus = "assigned"
	ReplicaReady    ReplicaStatus = "ready"
)

type Node struct {
	NodeID string     `json:"node_id"`
	Addr   string     `json:"addr"` // agent HTTP host:port
	Slots  int        `json:"slots"`
	Status NodeStatus `json:"status"`
}

type Replica struct {
	ReplicaID  string        `json:"replica_id"` // ReplicaIDFor(Seq)
	Seq        int           `json:"seq"`        // creation order, 1-based
	Generation uint64        `json:"generation"` // 0 until the first Assign
	Status     ReplicaStatus `json:"status"`
}

type Binding struct {
	ReplicaID  string `json:"replica_id"`
	NodeID     string `json:"node_id"`
	Slot       int    `json:"slot"` // 0 .. node.Slots-1
	Generation uint64 `json:"generation"`
}

type ClusterState struct {
	Desired  int                `json:"desired"`
	Nodes    map[string]Node    `json:"nodes"`    // key: node_id
	Replicas map[string]Replica `json:"replicas"` // key: replica_id
	Bindings map[string]Binding `json:"bindings"` // key: replica_id
}

func NewClusterState() ClusterState {
	return ClusterState{
		Nodes:    map[string]Node{},
		Replicas: map[string]Replica{},
		Bindings: map[string]Binding{},
	}
}

// Clone returns a deep copy (all fields are values, so copying the maps suffices).
func (s ClusterState) Clone() ClusterState {
	c := NewClusterState()
	c.Desired = s.Desired
	for k, v := range s.Nodes {
		c.Nodes[k] = v
	}
	for k, v := range s.Replicas {
		c.Replicas[k] = v
	}
	for k, v := range s.Bindings {
		c.Bindings[k] = v
	}
	return c
}

func ReplicaIDFor(seq int) string { return fmt.Sprintf("r-%04d", seq) }

// ---------- Raft commands (semantics in section 6) ----------

type CommandType string

const (
	CmdRegisterNode CommandType = "register_node"
	CmdSetDesired   CommandType = "set_desired"
	CmdAssign       CommandType = "assign"
	CmdMarkReady    CommandType = "mark_ready"
	CmdUnassign     CommandType = "unassign"
	CmdMarkNodeLost CommandType = "mark_node_lost"
)

// Command is JSON-encoded into the Raft log. Exactly one payload field matches Type.
type Command struct {
	Type         CommandType      `json:"type"`
	RegisterNode *RegisterNodeCmd `json:"register_node,omitempty"`
	SetDesired   *SetDesiredCmd   `json:"set_desired,omitempty"`
	Assign       *AssignCmd       `json:"assign,omitempty"`
	MarkReady    *MarkReadyCmd    `json:"mark_ready,omitempty"`
	Unassign     *UnassignCmd     `json:"unassign,omitempty"`
	MarkNodeLost *MarkNodeLostCmd `json:"mark_node_lost,omitempty"`
}

type RegisterNodeCmd struct {
	NodeID string `json:"node_id"`
	Addr   string `json:"addr"`
	Slots  int    `json:"slots"`
}

type SetDesiredCmd struct {
	Replicas int `json:"replicas"`
}

type AssignCmd struct {
	ReplicaID          string `json:"replica_id"`
	NodeID             string `json:"node_id"`
	Slot               int    `json:"slot"`
	ExpectedGeneration uint64 `json:"expected_generation"` // must equal replica.Generation
}

type MarkReadyCmd struct {
	ReplicaID  string `json:"replica_id"`
	Generation uint64 `json:"generation"`
}

type UnassignCmd struct {
	ReplicaID  string `json:"replica_id"`
	Generation uint64 `json:"generation"`
}

type MarkNodeLostCmd struct {
	NodeID string `json:"node_id"`
}

// ApplyResult is the state machine's answer. OK=false is a rejection, not a Go error.
type ApplyResult struct {
	OK         bool      `json:"ok"`
	Code       ErrorCode `json:"code,omitempty"`
	Created    []string  `json:"created,omitempty"`    // set_desired
	Generation uint64    `json:"generation,omitempty"` // assign: the new generation
}

// ---------- Store: scheduler logic sees Raft only through this ----------

type RaftInfo struct {
	SchedulerID  string `json:"scheduler_id"`
	Role         string `json:"role"` // leader | follower | candidate | shutdown
	Term         uint64 `json:"term"`
	LeaderID     string `json:"leader_id"`   // "" if unknown
	LeaderHTTP   string `json:"leader_http"` // "" if unknown
	CommitIndex  uint64 `json:"commit_index"`
	AppliedIndex uint64 `json:"applied_index"`
}

// Store is implemented by raftstore (real) and memstore (tests and early development).
type Store interface {
	// Apply replicates cmd and returns the state machine's result once applied on this node.
	// Go errors: *Error{ErrNotLeader}, or *Error{ErrNoQuorum} when apply_timeout_ms passes.
	Apply(ctx context.Context, cmd Command) (ApplyResult, error)
	// LinearizableRead confirms leadership with a quorum (VerifyLeader), waits until every
	// committed entry is applied (Barrier), then returns a deep copy.
	// Go errors: *Error{ErrNotLeader} or *Error{ErrNoQuorum}.
	LinearizableRead(ctx context.Context) (ClusterState, RaftInfo, error)
	// LocalState returns a deep copy of this node's applied state, with no freshness guarantee.
	LocalState() (ClusterState, RaftInfo)
	IsLeader() bool
	// LeaderCh receives true when this node becomes leader and false when it stops.
	LeaderCh() <-chan bool
	Close() error
}

// ---------- Scheduler HTTP bodies ----------

type SetDesiredRequest struct {
	Replicas int `json:"replicas"`
}

type SetDesiredResponse struct {
	Desired int      `json:"desired"`
	Created []string `json:"created"`
}

type CatalogEntry struct {
	ReplicaID  string `json:"replica_id"`
	NodeID     string `json:"node_id"`
	Addr       string `json:"addr"` // agent HTTP host:port
	Generation uint64 `json:"generation"`
}

type CatalogResponse struct {
	Term     uint64         `json:"term"`
	Index    uint64         `json:"index"`    // applied index at read time
	Replicas []CatalogEntry `json:"replicas"` // ready replicas on alive nodes, sorted by replica_id
}

type RunningReplica struct {
	ReplicaID  string `json:"replica_id"`
	Generation uint64 `json:"generation"`
}

type HeartbeatRequest struct {
	NodeID  string           `json:"node_id"`
	Addr    string           `json:"addr"`
	Slots   int              `json:"slots"`
	Running []RunningReplica `json:"running"` // starting + running replicas
}

type HeartbeatResponse struct {
	Release []RunningReplica `json:"release"` // the agent must stop exactly these
}

type StateResponse struct {
	Raft  RaftInfo     `json:"raft"`
	State ClusterState `json:"state"`
}

// ---------- Agent HTTP bodies ----------

type ApplyBindingRequest struct {
	Generation uint64 `json:"generation"`
	Slot       int    `json:"slot"`
}

type ApplyBindingResponse struct {
	ReplicaID  string `json:"replica_id"`
	Generation uint64 `json:"generation"`
}

type AgentReplica struct {
	ReplicaID        string `json:"replica_id"`
	Generation       uint64 `json:"generation"`
	Slot             int    `json:"slot"`
	State            string `json:"state"` // starting | running
	Active           int    `json:"active"`
	KVReservedTokens int    `json:"kv_reserved_tokens"`
}

// ---------- Generate (gateway and agent share the same body) ----------

type GenerateRequest struct {
	RequestID    string `json:"request_id"`
	InputTokens  int    `json:"input_tokens"`
	// OutputTokens is a SIMULATION ORACLE taken from the trace.
	// Only internal/sim may read it; routing code must never use it.
	OutputTokens int `json:"output_tokens"`
	MaxNewTokens int `json:"max_new_tokens"` // 0 means sim.max_new_tokens
}

// SSE event names and data payloads (wire format in section 10).
const (
	EventToken = "token"
	EventDone  = "done"
	EventError = "error"
)

type TokenEvent struct {
	Index int `json:"i"` // 0-based
}

type DoneEvent struct {
	Tokens    int    `json:"tokens"`
	ReplicaID string `json:"replica_id"`
}

type ErrorEvent struct {
	Code    ErrorCode `json:"code"`
	Message string    `json:"message"`
}

// ---------- Simulated engine: agent (WS1) <-> sim (WS4) ----------

type SimEvent struct {
	Kind  string    // EventToken | EventDone | EventError
	Index int       // EventToken: token index (0-based). EventDone: total tokens.
	Code  ErrorCode // EventError only
}

type Sequence interface {
	// Events is closed right after the final EventDone or EventError, or after Cancel.
	Events() <-chan SimEvent
	// Cancel stops the sequence and frees its KV reservation at once. Idempotent.
	// After Cancel the channel is closed without further events.
	Cancel()
}

type EngineStats struct {
	Active           int `json:"active"`
	KVReservedTokens int `json:"kv_reserved_tokens"`
}

type Engine interface {
	// Admit validates and reserves capacity without blocking.
	// Go errors: *Error{ErrBadRequest} or *Error{ErrCapacity}.
	Admit(req GenerateRequest) (Sequence, error)
	// Stop ends every sequence with EventError{ErrStreamBroken} and frees all KV. Idempotent.
	Stop()
	Stats() EngineStats
}

type EngineFactory func(replicaID string) Engine
```

## 6. Raft state machine (owner: Jingyu, WS2)

All placement state lives in one deterministic state machine, replicated by hashicorp/raft. The leader decides *what* to propose (section 7); the state machine only checks preconditions and applies effects, so a stale or racing proposal is rejected with a code instead of corrupting state. Requests, tokens and individual heartbeats never enter the log.

**Package `internal/state`**

```go
// Apply mutates s in place and returns the result. It must be pure and deterministic:
// no clock, no randomness, no I/O, and nothing that depends on map iteration order.
func Apply(s *api.ClusterState, cmd api.Command) api.ApplyResult

// CheckInvariants returns one message per violated invariant; empty means OK.
func CheckInvariants(s api.ClusterState) []string
```

**Command rules.** Preconditions are checked top to bottom; the first one that fails returns `OK=false` with that code and changes nothing.

| Command | Preconditions (in order → code on failure) | Effect when OK |
| --- | --- | --- |
| `register_node` | node\_id non-empty and slots ≥ 1 → `bad_request` | New node: add it as `alive`. Existing node: set `alive`, update addr; update slots only if the node has no bindings. |
| `set_desired` | replicas ≥ 0 → `bad_request`; replicas ≥ current replica count → `scale_down_unsupported` | Create replicas with seq = count+1 … replicas, id `ReplicaIDFor(seq)`, generation 0, `pending`. Set `Desired`. `Created` lists the new ids in seq order (empty when equal). |
| `assign` | replica exists → `unknown_replica`; replica is `pending` → `bad_state`; `expected_generation` = replica generation → `stale_generation`; node exists → `unknown_node`; node `alive` → `node_not_alive`; 0 ≤ slot < node slots → `slot_out_of_range`; no binding uses (node, slot) → `slot_taken` | generation += 1; write the binding with the new generation; replica becomes `assigned`. Result carries the new `Generation`. |
| `mark_ready` | replica exists → `unknown_replica`; a binding exists with this generation → `stale_generation`; already `ready` → OK, no change; replica is `assigned` → `bad_state`; bound node `alive` → `node_not_alive` | Replica becomes `ready`. |
| `unassign` | replica exists → `unknown_replica`; a binding exists with this generation → `stale_generation` | Delete the binding; replica becomes `pending`; generation unchanged. |
| `mark_node_lost` | node exists → `unknown_node`; already `lost` → OK, no change | Node becomes `lost`. Every binding on it is deleted and its replica becomes `pending` (generation unchanged). |

**Invariants** (`CheckInvariants`, also run by the checker on every snapshot)

1. Every binding's replica exists, and binding generation = replica generation.
2. A replica is `assigned` or `ready` if and only if it has a binding; `pending` replicas have none.
3. On each node, bindings ≤ slots, every slot index is in range, and no slot index repeats.
4. No binding points at a `lost` node.
5. Replica count = `Desired`, with ids `r-0001` … in seq order.

Cross-snapshot checks (checker only): a replica's generation never decreases; after a leader kill, every binding committed before the kill is unchanged unless its node became `lost`.

**Package `internal/raftstore`** implements `api.Store`:

- Stores: `raftboltdb.NewBoltStore(<data_dir>/<id>/raft.db)` as log and stable store; `raft.NewFileSnapshotStore(<data_dir>/<id>, retain_snapshots, os.Stderr)`; `raft.NewTCPTransport(<raft addr>, nil, 3, 10s, os.Stderr)`.
- Identity: `ServerID` = scheduler id, `ServerAddress` = its raft address from config. Timeouts come from `scheduler.raft.*`.
- Bootstrap: when `raft.HasExistingState` is false, only `s1` calls `BootstrapCluster` with all three servers. `s2` and `s3` never bootstrap; they wait to be contacted.
- FSM `Apply`: decode the JSON `api.Command`; on a decode failure return `ApplyResult{OK:false, Code:bad_request}`. Otherwise call `state.Apply` under the write lock and return its result. Track the applied index.
- FSM `Snapshot` / `Restore`: the whole `ClusterState` as JSON.
- `Apply(ctx, cmd)`: not leader → `not_leader`. Otherwise `raft.Apply(bytes, apply_timeout)`. Map `raft.ErrNotLeader` and `raft.ErrLeadershipLost` to `not_leader`; any timeout to `no_quorum`; otherwise return the FSM response.
- `LinearizableRead`: within a 1 s context, `VerifyLeader().Error()` (not leader → `not_leader`, anything else → `no_quorum`), then `Barrier(apply_timeout).Error()`, then a deep copy under the read lock.
- `LeaderHTTP`: map the leader's server id to its HTTP address from config.
- `LeaderCh`: set `raft.Config.NotifyCh` to a channel with buffer 16 and forward it. Do not use `raft.LeaderCh()`.
- `Role` is `raft.State().String()` in lower case.

Constructor: `raftstore.New(cfg config.Config, id string, log *slog.Logger) (*Store, error)`. The transport binds `0.0.0.0:<raft port>` and advertises the config raft address resolved with `net.ResolveTCPAddr`, so the same code works with compose hostnames and with EC2 IPs.

**Package `internal/memstore`** implements `api.Store` without Raft, for other workstreams' tests (due Nov 20): `memstore.New() *Store`; `Apply` calls `state.Apply` under a mutex; it starts as leader and sends `true` on `LeaderCh`; `SetLeader(bool)` lets tests simulate losing leadership (calls then return `not_leader`).

## 7. Scheduler (owner: Siyue, WS1)

The scheduler is stateless apart from leader-only memory (heartbeat times, dispatch attempts). Everything durable goes through `api.Store`, so the same code runs on memstore in tests and on raftstore in production.

**Package `internal/scheduler`:** `New(cfg config.Config, id string, store api.Store, log *slog.Logger) *Scheduler`, `(*Scheduler).Handler() http.Handler`, `(*Scheduler).Run(ctx context.Context) error`. `cmd/scheduler` only builds the raftstore and calls these.

**Leadership.** `Run` watches `store.LeaderCh()`.

- On `true`: set `lastSeen[node] = now` for every alive node in `LocalState()` (a grace period, so a new leader never declares nodes lost on its first tick). Clear the dispatch tracker and the missing-heartbeat counters. Start the reconciler (every `reconcile_interval_ms`) and the detector (every `detector_interval_ms`) under a leader context.
- On `false`: cancel the leader context. All leader memory is discarded.

**Placement** is a pure function, `Place(s api.ClusterState) (nodeID string, slot int, ok bool)`:

1. Candidates are `alive` nodes with fewer bindings than slots.
2. Pick the candidate with the fewest bindings; break ties by smallest `node_id`.
3. Use the smallest free slot index on that node. No candidate: `ok = false`.

**Reconciler tick** (leader only)

1. Read `LocalState()`.
2. For each `pending` replica in `seq` order: call `Place`. If nothing is free, stop this step. Otherwise `Apply(assign{replica, node, slot, expected_generation = replica.generation})`. A rejection ends the step for this tick. After a success, update the local copy before placing the next replica.
3. For each `assigned` replica: if no dispatch is in flight for (replica, generation) and its backoff has passed, start one goroutine that sends `PUT /v1/replicas/{id}` `{generation, slot}` to the bound node's address, with timeout `dispatch_timeout_ms`.
   - `200` with a matching generation → `Apply(mark_ready{replica, generation})`.
   - `409 stale_generation` → log it and do nothing more.
   - Any other outcome (network error, timeout, 5xx) → attempts += 1 and retry after `dispatch_retry_backoff_ms`. At `dispatch_max_attempts` → `Apply(unassign{replica, generation})`, which sends it back to `pending`.
4. The dispatch tracker is keyed by (replica, generation) and lives in leader memory. A new leader re-dispatches every `assigned` replica; the agent's PUT is idempotent.

**Detector tick** (leader only): for each `alive` node, if `now − lastSeen[node] > node_lost_after_ms` → `Apply(mark_node_lost{node})`. A node with no `lastSeen` entry gets `now`.

**Heartbeat handler** (`POST /v1/heartbeat`, leader only)

1. Set `lastSeen[node] = now`.
2. If the node is unknown or `lost`, or its addr or slots differ from the request → `Apply(register_node)`, then re-read the state.
3. `release` = every running entry that has no binding for that replica on this node with the same generation.
4. For each binding on this node whose replica is `ready` but missing from `running`: missing += 1. When it reaches `ready_missing_heartbeats` (2) → `Apply(unassign{replica, generation})`. A replica that shows up again resets its counter. This handles an agent that restarted with an empty registry before it was declared lost.
5. Return `200 {"release": [...]}`, sorted by replica id; an empty list is `[]`, never `null`.

**HTTP API**

| Method and path | Served by | Success | Errors |
| --- | --- | --- | --- |
| `POST /v1/desired` `{"replicas": n}` | leader | 200 `SetDesiredResponse` | 400 `bad_request`, 409 `scale_down_unsupported`, 421 `not_leader`, 503 `no_quorum` |
| `GET /v1/catalog` | leader | 200 `CatalogResponse`: `ready` replicas on `alive` nodes, joined with node addr, sorted by replica id, read through `LinearizableRead` | 421 `not_leader`, 503 `no_quorum` |
| `POST /v1/heartbeat` | leader | 200 `HeartbeatResponse` | 400 `bad_request`, 421 `not_leader`, 503 `no_quorum` |
| `GET /v1/state` | any scheduler | 200 `StateResponse` from `LocalState()` | none |
| `GET /healthz` | any | 200 `ok` | none |
| `GET /metrics` | any | Prometheus text | none |

Every 421 carries `ErrorBody{code: not_leader, leader_http}` (empty `leader_http` when unknown). A store error `no_quorum` maps to 503 everywhere.

## 8. Node agent (owner: Siyue, WS1)

The agent hosts simulated replicas, enforces generation fencing on every command and request, and reports what it runs. It keeps nothing on disk: a restarted agent starts empty, and the scheduler reconciles it through heartbeats.

**Package `internal/agent`:** `New(cfg config.Config, nodeID string, factory api.EngineFactory, log *slog.Logger) *Agent`, `Handler() http.Handler`, `Run(ctx) error` (the heartbeat loop). `cmd/agent` passes `sim.NewFactory(cfg.Sim)`; tests pass a fake engine.

**Registry.** A map `replica_id → {generation, slot, state (starting | running), engine}` guarded by a mutex, plus one mutex per replica id so two PUTs for the same replica never interleave.

**`PUT /v1/replicas/{replica_id}`** with body `ApplyBindingRequest`

1. Slot outside `[0, slots)` → 400 `bad_request`.
2. Registry has a higher generation → 409 `stale_generation`.
3. Same generation: if `running` → 200 at once; if `starting` → wait until `running` (or the request is cancelled), then 200.
4. No entry or a lower generation: `Stop()` the old engine if present and remove it; insert `{generation, slot, starting, factory(replica_id)}`; sleep `replica_start_ms`; set `running`; return 200 `ApplyBindingResponse`.

The agent trusts the scheduler about slots and does not check slot collisions between replicas.

**`POST /v1/replicas/{replica_id}/generate`** with body `GenerateRequest`

1. No entry, or entry not `running` → 404 `unknown_replica`.
2. `X-Tide-Generation` missing or not a number → 400 `bad_request`; different from the entry's generation → 409 `stale_generation`.
3. Body fails to decode → 400 `bad_request`.
4. `engine.Admit(req)`: `capacity` → 429; `bad_request` → 400.
5. Otherwise answer 200 as an SSE stream (section 10) and copy every `SimEvent` to the wire: `token` → `{"i": n}`, `done` → `{"tokens": n, "replica_id": id}`, `error` → `{"code", "message"}`.
6. When the client disconnects (`r.Context().Done()`), call `seq.Cancel()` and return.

**Other endpoints:** `GET /v1/replicas` returns `[]AgentReplica` sorted by id; `GET /healthz`; `GET /metrics`.

**Heartbeat loop** (every `heartbeat_interval_ms`)

1. Build `HeartbeatRequest` from all registry entries, both `starting` and `running`.
2. Send it to the current leader guess (initially the first scheduler in config) with a 1 s timeout.
3. `200`: for each entry in `release`, if the registry holds that replica with that exact generation, `Stop()` its engine and remove it.
4. `421` with `leader_http`: switch the guess and resend once immediately.
5. Network error, 503, or 421 without a hint: move the guess to the next scheduler in config order and wait for the next tick.

## 9. Simulated replica engine (owner: Jian, WS4)

Each replica is one `sim.Engine` running continuous batching with a fixed cost model. It runs no model weights; it sleeps for the modelled time and emits numbered tokens. The constants are fixed in config (section 4) and are not calibrated against a real GPU; the report must say so.

**Package `internal/sim`:** `New(replicaID string, cfg config.Sim) *Engine` (implements `api.Engine`) and `NewFactory(cfg config.Sim) api.EngineFactory`.

**Admission** (`Admit`, never blocks, under the engine mutex)

1. `max_new = req.MaxNewTokens`, or `sim.max_new_tokens` when 0.
2. Require `input_tokens ≥ 1`, `1 ≤ output_tokens ≤ max_new` and `max_new ≤ sim.max_new_tokens`; otherwise `bad_request`.
3. `need = input_tokens + max_new` KV tokens.
4. Reject with `capacity` if the number of live sequences ≥ `max_active_seqs`, or if reserved + need > `kv_budget_tokens`. Live sequences are `active`, `joining`, and the set J of the iteration in progress (J leaves `joining` when the iteration starts and enters `active` when it ends; it counts the whole time). There is no waiting queue.
5. Otherwise reserve `need`, append the sequence to `joining`, and return it. Its events channel has buffer `output_tokens + 1`, so the engine never blocks on a slow reader.

**Iteration loop** (one goroutine per engine)

1. Wait until `joining` or `active` is non-empty.
2. Under the lock, take all of `joining` as J and the live `active` set as A. Let n = |A| + |J|.
3. Sleep for the iteration time below, multiplied by `time_scale`, without holding the lock.
4. Under the lock again, every non-cancelled sequence in A ∪ J emits one `token` event with index = tokens emitted so far. A sequence that has now emitted `output_tokens` tokens emits `done` (Index = `output_tokens`), closes its channel, frees its KV and leaves. The rest of J joins `active`.
5. Sequences admitted during the sleep wait in `joining` for the next iteration.

```latex
t_{\text{iter}} = a \sum_{s \in J} \text{input}_s + b_0 + b_1 \, n \qquad a = 0.06\ \text{ms/token},\; b_0 = 20\ \text{ms},\; b_1 = 2\ \text{ms}
```

Worked example: one request with 1,000 input and 3 output tokens on an idle replica. Iteration 1 takes 60 + 20 + 2 = 82 ms and emits token 0, so TTFT ≈ 82 ms. Iterations 2 and 3 take 22 ms each and emit tokens 1 and 2; `done` follows token 2. With 4 sequences decoding, ITL = 20 + 2·4 = 28 ms.

**Cancel and Stop**

- `Cancel()` (idempotent, via `sync.Once`): mark the sequence cancelled, free its KV at once, close its channel without further events. The loop drops it at the next boundary.
- `Stop()` (idempotent): every live sequence receives `error` with code `stream_broken`, then its channel closes; all KV is freed; the loop exits. `Admit` after `Stop` returns `capacity`.
- `Stats()` returns the current active count (A ∪ J) and reserved KV tokens.

## 10. Gateway and SSE (owner: Jian, WS4)

The gateway routes each request once, streams the replica's tokens back, and never retries. Safety does not depend on the gateway: a stale route is rejected by the agent's generation check.

**SSE wire format** (shared by agent → gateway and gateway → client)

- Response headers: `Content-Type: text/event-stream`, `Cache-Control: no-cache`, `Connection: keep-alive`, `X-Accel-Buffering: no`.
- Each event is exactly `event: <name>\ndata: <one-line JSON>\n\n`, flushed immediately. No comments, no keep-alive pings, no `id:` lines.
- A stream carries zero or more `token` events and then exactly one `done` or `error`, after which the server closes it.

```text
event: token
data: {"i":0}

event: token
data: {"i":1}

event: done
data: {"tokens":2,"replica_id":"r-0002"}

```

**Package `internal/sse`** (due M0, Nov 18, because the agent and the replayer use it): `NewWriter(w http.ResponseWriter) (*Writer, error)` (fails if `w` cannot flush), `(*Writer).Send(event string, v any) error`, `NewReader(r io.Reader) *Reader`, `(*Reader).Next() (event string, data []byte, err error)` returning `io.EOF` at a clean end.

**Package `internal/gateway`:** `New(cfg config.Config, log *slog.Logger) *Gateway`, `Handler()`, `Run(ctx)` (the catalog refresher). `cmd/gateway` flags: `--policy` overrides `gateway.policy`; `--seed <n>` overrides `gateway.seed`; `--static-catalog <file.json>` loads a fixed `CatalogResponse` and disables the refresher (used until M2).

**Catalog cache.** Every `catalog_refresh_ms`, `GET /v1/catalog` from the leader guess with a 1 s timeout. On 200, replace the cached list and set `lastOK = now`. On 421 with a hint, switch the guess and retry once. On anything else, move the guess to the next scheduler in config order. The catalog is usable only while `now − lastOK ≤ catalog_max_staleness_ms` (2 s).

**`POST /v1/generate`**

1. Decode `GenerateRequest`. Empty `request_id`, `input_tokens < 1` or `output_tokens < 1` → 400 `bad_request`.
2. Catalog not usable → 503 `catalog_unavailable`. Usable but empty → 503 `no_ready_replica`.
3. Pick one replica. `random`: uniform over the catalog. `least_inflight`: the replica with the fewest in-flight requests counted by this gateway, ties broken uniformly at random. The RNG is seeded from `gateway.seed` and guarded by a mutex. Routing code must never read `OutputTokens`.
4. Increment `inflight[replica]` and decrement it when the request ends, whatever the outcome.
5. Send `POST http://<addr>/v1/replicas/<id>/generate` with `X-Tide-Generation` and `X-Tide-Request-ID`, the same body, a dial timeout of `upstream_connect_timeout_ms`, and a context that ends at `request_deadline_ms` after the gateway received the request or when the client disconnects.
6. Map the upstream answer as below. Never retry on another replica.
7. On upstream 200, answer 200 with SSE headers plus `X-Tide-Replica: <id>`, and relay each event as it arrives. If the upstream ends without `done` or `error`, send `error` `stream_broken`. If the deadline passes mid-stream, send `error` `deadline_exceeded` and cancel the upstream.

| Upstream result before streaming | Gateway answers |
| --- | --- |
| 200 | 200 SSE stream (step 7) |
| 429 `capacity` | 429 `capacity` |
| 409 `stale_generation` | 503 `stale_generation` |
| 404 `unknown_replica` | 503 `unknown_replica` |
| 400 `bad_request` | 400 `bad_request` |
| Connection error, dial timeout, any other status | 502 `upstream_unreachable` |

**Known behavior, measured in E3 (do not fix it).** A replica on a dead agent fails every request at once with a connection error, so its in-flight count returns to 0 immediately. `least_inflight` therefore prefers the dead replica over a healthy, busy one until the catalog drops it (4–7.5 s after the kill). The gateway has no health check, no retry and no outlier ejection; adding any of them needs a `design:` PR.

## 11. Trace, replayer and result schema (owner: Tian, WS3)

One fixed 400-request window of the Azure conversation trace is replayed open-loop. Every run writes one CSV row per request plus a `.meta.json`, and all figures come from those files. Since v1.2 this section describes what `ws3/bench-deploy` built; `docs/ws3.md` has the same tables with more detail.

**The window** (`data/window.csv`, made by `scripts/make_window.py --search`)

| Window fact | Value |
| --- | --- |
| Source | `AzureLLMInferenceTrace_conv.csv` (Azure Public Dataset, 2023 conversation trace) |
| Selection | `--search` picks the 400-row window closest to the targets mean input 1,112, mean output 274, span 76.5 s and 6% long prompts; it starts at row 1044 of the trace |
| Filter | drops prompts where `input + min(output, max_new_tokens) > kv_budget_tokens` (one row in the whole trace) |
| Request ids | `q0001` … `q0400` |
| Span and rate at r = 1 | 74.13 s, 5.4 requests/s; inter-arrival CV ≈ 1.0, longest gap 1.18 s |
| Input tokens | mean 1,137, median 1,050, p95 4,075, max 6,066 (24 of the 400 prompts are longer than 4,000 tokens) |
| Output tokens | mean 278, median 376, p95 468, max 1,000 |

A request takes about 278 × 26 ms ≈ 7 s, one replica serves about 0.55 requests/s, and the usable rates are far below r = 1 (see the pilot in §12). The longest prompt (6,066 + 1,024 reserved tokens) still fits the 12,288-token KV budget.

**Replayer** (`cmd/replay`, `internal/replay`)

- Flags: `-config`, `-trace`, `-gateway <url>`, `-rate <r>`, `-warmup <n>`, `-drain <duration>`, `-limit <n>` (first n requests only), `-out <csv>`, `-run-id`, `-metrics-addr`, `-label key=value` (repeatable: `experiment`, `policy`, `replicas`, `rate_name`, `seed`, `rep`, `fault`), `-log-level`. Defaults come from the `bench` and `cluster` sections of the config.
- Open loop: request i is sent at `arrival_s_i / r` after the run start, independent of earlier responses. The gateway seed is not a replayer flag: run scripts start the gateway with `-seed $((42 + rep))` and record it as a label.
- Responses are parsed as the §10 SSE format. After the last send the replayer waits for open streams until `-drain`, then cancels the rest (`error_code = drain_timeout`).
- Output: the CSV below and `<out>.meta.json` with `run_id`, `rate`, `start_unix_ms`, the labels and a summary. Exit status 0 when the run finished (rejections are a result, not an error), 1 when it could not run or was interrupted.
- Run order, fresh clusters and fault injection are in `scripts/run_matrix.sh pilot|e1|e2|e3|all`, for the laptop (`TIDE_TARGET=local`) and AWS (`TIDE_TARGET=aws`).

**Result CSV columns** (frozen in v1.2; one row per request that was sent, in trace order; an empty cell means "not applicable")

| Column | Meaning |
| --- | --- |
| `run_id` | the `-run-id` flag, or the file name |
| `request_id`, `input_tokens`, `output_tokens` | copied from the trace |
| `warmup` | `1` for the first `bench.warmup_requests` requests |
| `scheduled_s` | planned send time, `arrival_s / rate`, in seconds after the run start |
| `sent_s` | actual send time in seconds after the run start (`sent_s − scheduled_s` is the open-loop slip) |
| `sent_unix_ms` | actual send time on the bench host's wall clock, which the checker and fault scripts share |
| `http_status` | the gateway's status, empty if no response arrived |
| `outcome` | `ok` (200 and a `done` event), `rejected` (429), `failed` (everything else) |
| `error_code` | an `api.ErrorCode` from the body or the `error` event, or one of the replayer's own codes: `gateway_unreachable`, `drain_timeout`, `bad_response` |
| `replica_id` | `X-Tide-Replica`, or `replica_id` from the `done` event |
| `ttft_ms` | send to the first `token` event |
| `latency_ms` | send to the final byte |
| `tokens` | number of `token` events received |
| `itl_mean_ms` | mean gap between tokens (needs at least 2 tokens) |

**Analysis definitions** (`analysis/summarize.py`, `analysis/figures.py`; the replayer's summary uses the same definitions)

- Measured requests are rows with `warmup = 0`.
- **Rejection rate:** 429 responses divided by measured requests.
- **Goodput:** `ok` measured requests divided by the span from the first to the last `scheduled_s` among measured requests.
- **TTFT percentiles:** over successful measured requests, with linear interpolation (numpy's default).
- **Gap failures:** failed requests whose `error_code` is `upstream_unreachable`, `stream_broken`, `unknown_replica` or `stale_generation`. The replay CSV also gives `fault_to_last_gap_failure_s`; recovery times come from the checker timeline (WS2).
- For each configuration, report the median and the min–max over 3 repetitions. `analysis/summarize.py` writes `runs.csv` and `table.md`, each value next to its prediction from `analysis/predictions.json`.

## 12. Experiments (locked protocol)

Three experiments, three repetitions each, 27 runs in total (E1 6, E2 12, E3 9). Arrival rates are derived from one pilot measurement; nothing else is tuned after M3. In every run the gateway starts with `--seed $((42 + rep))`, rep = 1, 2, 3.

**Pilot (M3; Tian and Jian).** With 2 replicas, `random` and seed 42, replay the window once at each r in {0.0625, 0.125, 0.25, 0.5, 1}. Pick the r whose 429 rate is closest to 20% (on a tie, the smaller r). Write it to `bench.rate_e1` and tag the repo `v1.1-frozen`. Then E2 uses `2 × r_E1` and `8 × r_E1`, and `r_E3 = r_E1`. The model predicts `r_E1 = 0.125` (0.65 requests/s); if the pilot picks a different rate, find out why before going on.

| Experiment | Held fixed | Varied | Runs | Output |
| --- | --- | --- | --- | --- |
| E1 Routing (Tian, Jian) | 2 replicas, rate `r_E1`, 400-request window, 50 warm-up | `random` vs `least_inflight` | 2 × 3 = 6, order R L R L R L | Fig 1: 429 rate per policy (median bar, min–max whisker). Table: success rate, goodput, TTFT p50 and p95, mean ITL |
| E2 Scaling (Tian, Siyue) | `least_inflight`, same window | 2 vs 4 replicas, at rate `2 × r_E1` and at rate `8 × r_E1`, fresh cluster every run | 2 × 2 × 3 = 12; all of `2 × r_E1` first, then `8 × r_E1`; within a rate, order 2 4 2 4 2 4 | Fig 2: goodput vs replicas, one line per rate (median, min–max), with the offered rate drawn as a dashed line. Table: 429 rate, TTFT p95, ready replicas at start |
| E3 Recovery (Jingyu, Siyue) | 2 replicas (one per node), rate `r_E3 = r_E1`, requests scheduled in the first 240 s (`-limit 172`), fault at t = 60 s | (a) leader kill, `least_inflight`; (b) agent `node-a` kill, `least_inflight`; (c) agent `node-a` kill, `random` | 3 × 3 = 9, order a b c a b c a b c | `e3_summary.csv`: recovery times, failed requests by outcome, gap failures, invariant result |

**Run setup**

- *Fresh cluster* (every E2 run, every E3 run, the first E1 run): stop everything, wipe every scheduler `data_dir`, start s1–s3, both agents and the gateway, wait for a leader, `POST /v1/desired`, wait until the catalog lists that many ready replicas (60 s timeout), then idle 10 s.
- *Between E1 runs:* keep the cluster; restart only the gateway with the next `--policy` and `--seed`; wait until both agents report 0 active sequences.
- The replayer, checker and fault scripts all run on the bench host, so they share one clock. Each run writes `<run_id>.csv`, `<run_id>.meta.json`, and for E3 `<run_id>.checker.jsonl` and `<run_id>.events.jsonl`.

**E3 procedure**

1. Fresh cluster with 2 replicas; confirm one replica sits on each node.
2. Start the checker: every 100 ms it calls `GET /v1/state` and `GET /v1/catalog` on all three schedulers and appends one JSON line per poll (wall time, scheduler, role, term, leader, ready replicas, lost node ids, the catalog's replica ids with node and generation, `CheckInvariants` result).
3. Start the replay. At t = 60 s run the fault script, which appends `{event, kind, target, wall_ts}` to the events file.
   - Leader kill: `kill_leader.sh` finds the scheduler reporting `role = leader` and SIGKILLs it.
   - Agent kill: `kill_agent.sh node-a` SIGKILLs agent `node-a`.
4. Do not restart the killed process during the run. Afterwards, `restart.sh` brings it back; confirm the scheduler rejoins as a follower, or the agent re-registers.

**E3 measurements** (all times from the kill)

| Measure | Definition | Fault |
| --- | --- | --- |
| Catalog recovery | First successful `GET /v1/catalog` from any scheduler in the checker log | Leader kill |
| Replica recovery | First catalog with 2 ready replicas, both on alive nodes | Agent kill |
| New-request recovery | `send_s` of the first request sent after the kill that succeeds | Both |
| Failed requests | Non-success outcomes among requests sent in \[kill − 10 s, kill + 30 s\], by outcome. `rejected_429` is capacity, not the fault: report it in its own column | Both |
| Gap failures | Failed requests with `error_code` `upstream_unreachable`, `stream_broken`, `unknown_replica` or `stale_generation` (section 11). The gap itself runs from the kill to the first checker poll whose catalog no longer lists the dead node's replica; report its length and the requests sent in it | Agent kill, both policies |
| Safety | `CheckInvariants` empty on every snapshot; bindings committed before a leader kill unchanged after the new election; generations never decrease | Both |

Sanity bound for the agent kill: the last heartbeat arrived 0–2 s before the kill and the detector ticks every 1 s, so the node is declared lost 4–7 s after the kill. Add up to 0.5 s to reconcile and 2 s to start the replica: replica recovery should land between 6 and 9.5 s. A result outside that is a bug to investigate before reporting.

Sanity bound for the leader kill: a follower starts an election 1–2 s after the leader's last contact, so catalog recovery should land between 1 and 2.5 s. The gateway's cached catalog stays usable for 2 s, so at most about one request should get `503`, and no stream that was already running should break (the data path does not go through Raft).

### Predicted results (`analysis/model.py`)

`analysis/model.py` is a discrete-event model of §9 (admission, iteration loop, cost model), §10 (the two policies, no retry) and the agent-kill timeline above. It has no network, no Raft and no HTTP. `python3 analysis/predict.py` runs it over 20 seeds (42–61) for every configuration in `scripts/run_matrix.sh`, with E3 limited and faulted as in the table above, and writes `analysis/predictions.json`. The table below shows the same numbers: median \[min–max\] over the 20 seeds. They replace the Dec 7 numbers, which came from seeds 43–45 only (issue #10). Rerun `predict.py` whenever the window, `rate_e1` or the model changes; `analysis/summarize.py` prints each range next to the measured median and marks it "in range" or "outside".

**Compare with a range, not one seed.** The gateway's `random` draws from Go's RNG and the model from Python's, so the same seed routes requests differently in the two, and matching seeds between them buys nothing. One model seed is not a prediction for one system run: at r = 0.25 the model's seed 42 gives 38.9%, while 20 seeds range 38.9–43.7%.

| Run | Prediction |
| --- | --- |
| Pilot, 429 rate at r = 0.0625 / 0.125 / 0.25 / 0.5 / 1 | 3.3% \[1.4–4.3\] / 16.3% \[11.7–18.3\] / 40.6% \[38.9–43.7\] / 65.7% \[63.1–68.3\] / 82.0% \[80.0–84.6\], so `r_E1 = 0.125` |
| E1 `random` | 429 rate 16.3% \[11.7–18.3\], goodput 0.542 \[0.529–0.571\] requests/s, TTFT p50 100 ms, p95 268 ms \[243–276\] |
| E1 `least_inflight` | 429 rate 8.9% \[8.3–9.1\], goodput 0.590 \[0.588–0.594\] requests/s, TTFT p50 100 ms, p95 267 ms \[266–272\] |
| E1 `random`, one fixed seed on all three repetitions | the same number three times: repetitions differ only through the seed |
| E2 at `2 × r_E1` (offered 1.29 requests/s) | 2 replicas: goodput 0.843 \[0.829–0.854\], 429 rate 34.9%. 4 replicas: goodput 1.247 \[1.239–1.250\], 429 rate 3.7%. Ratio 1.48, capped by the offered load |
| E2 at `8 × r_E1` (offered 5.18 requests/s) | 2 replicas: goodput 0.991 \[0.917–1.095\], 429 rate 80.9%. 4 replicas: goodput 2.012 \[1.864–2.131\], 429 rate 61.1%. Ratio 2.03 |
| E3 agent kill, timeline | node lost 4–7 s after the kill; replica recovery 7.9 s \[6.3–9.1\] |
| E3 agent kill, `least_inflight` | 8 \[6–9\] gap failures per run. The dead replica's in-flight count drops to 0 when its streams break, so nearly every request in the gap goes to it and gets 502 |
| E3 agent kill, `random` | 6 \[2–9\] gap failures per run: about half of the gap requests go to the live replica |
| E3 leader kill | not modelled; use the sanity bound above |

How to use the predictions:

- Rejections are almost all `max_active`; `kv_budget` causes under 1% at every rate. If the real system shows many `kv_budget` rejects, the KV accounting has a bug.
- A measured median more than 3 percentage points (429 rate) or 25% (goodput, TTFT, recovery time) away from its prediction is investigated before it is reported. Whatever the cause turns out to be, the report shows the measured value and the prediction side by side.
- Saturated cells are sensitive to step timing. Native dry runs measure about 1.8% more time per token than the model end to end (29.2 against 28.7 ms at E2 8× with 2 replicas), and feeding that into the model (`python3 analysis/predict.py --step-scale 1.018 --out /tmp/p.json`) moves E2 8×, 2 replicas from 0.991 \[0.917–1.095\] to 0.910 \[0.829–1.021\] goodput, where the dry runs measured 0.87–0.90. Before calling a gap in such a cell a bug, compare the measured time per token with the model's.
- The model shares the simulator's constants, so agreement shows that the code follows this doc. It says nothing about real GPUs.

Fault scripts take `--target local` (`docker compose kill -s SIGKILL <service>`), `--target native` (`scripts/native.sh kill <id>`, plain processes without Docker) or `--target aws` (SSH to the host's fixed IP from `config/tide.aws.yaml`, then `docker kill tide`).

## 13. Observability

Every process logs JSON to stdout and serves Prometheus `/metrics` with the exact names below. Tian owns `internal/obs`, collection and storage; each component's owner emits its own events and metrics.

**Package `internal/obs`** (Tian, due M0): `NewLogger(component, id string, level slog.Level) *slog.Logger` (JSON to stdout; every line carries `component` and `id`), `NewRegistry() *prometheus.Registry` (with Go and process collectors), `Handler(reg) http.Handler`.

**Required log events** (`msg` exactly as written; log on change, never per tick)

| `msg` | Emitted by | Fields |
| --- | --- | --- |
| `raft_role_changed` | scheduler | role, term, leader\_id |
| `assign_committed` | scheduler | replica\_id, node\_id, slot, generation |
| `dispatch_failed` | scheduler | replica\_id, generation, attempt, error |
| `replica_ready` | scheduler | replica\_id, generation |
| `replica_unassigned` | scheduler | replica\_id, generation, reason (`dispatch_failed`, `missing_from_heartbeat`) |
| `node_lost` | scheduler | node\_id |
| `heartbeat_release` | scheduler | node\_id, replica\_id, generation |
| `replica_started`, `replica_stopped` | agent | replica\_id, generation |
| `stale_generation_rejected` | agent | replica\_id, have, got |
| `admission_rejected` | agent | replica\_id, reason (`max_active`, `kv_budget`) |
| `request_finished` | gateway | request\_id, replica\_id, policy, outcome, ttft\_ms |
| `catalog_refresh_failed` | gateway | scheduler, error |

**Metrics**

| Name | Type | Labels | Emitted by |
| --- | --- | --- | --- |
| `tide_sched_is_leader` | gauge | none | scheduler |
| `tide_sched_raft_term` | gauge | none | scheduler |
| `tide_sched_applied_index` | gauge | none | scheduler |
| `tide_sched_replicas` | gauge | status | scheduler |
| `tide_sched_nodes` | gauge | status | scheduler |
| `tide_sched_apply_total` | counter | type, result (`ok`, `rejected`, `error`) | scheduler |
| `tide_sched_dispatch_total` | counter | result (`ok`, `stale`, `error`) | scheduler |
| `tide_agent_replicas` | gauge | state | agent |
| `tide_agent_active_sequences` | gauge | replica\_id | agent |
| `tide_agent_kv_reserved_tokens` | gauge | replica\_id | agent |
| `tide_agent_admission_rejects_total` | counter | replica\_id, reason | agent |
| `tide_agent_stale_rejects_total` | counter | none | agent |
| `tide_gateway_requests_total` | counter | policy, outcome | gateway |
| `tide_gateway_inflight` | gauge | replica\_id | gateway |
| `tide_gateway_catalog_age_seconds` | gauge | none | gateway |
| `tide_gateway_catalog_replicas` | gauge | none | gateway |
| `tide_gateway_ttft_seconds` | histogram, buckets 0.05 0.1 0.25 0.5 1 2.5 5 10 30 | policy | gateway |

Gateway `outcome` labels match the CSV outcomes in section 11 (excluding `drain_timeout` and `client_error`, which only the client can see).

**Collection**

- Local: logs to the terminal; a Prometheus container in compose scrapes every process every 1 s.
- AWS: every container uses `--log-driver awslogs` with group `/tide` and stream = process id. Prometheus on the bench host scrapes every 1 s.
- After each run, `analysis/prom_dump.py` (planned) saves the run window of `is_leader`, `raft_term`, `catalog_age_seconds`, `inflight` and `active_sequences` to `<run_id>.prom.json`. These series explain results; the figures come from the CSVs.

## 14. Workstreams, mocks and acceptance tests

Each workstream can start on Nov 18 against mocks it builds itself from this doc; nobody waits on another person's real code until an integration gate (section 15). A package is done when its named tests pass under `go test -race` and its gate demo works.

| Workstream | Owner | Owns | Builds against until the gate | Hands to others |
| --- | --- | --- | --- | --- |
| WS1 Control logic | Siyue Chen | `internal/api`, `internal/config`, `internal/scheduler`, `internal/agent`, `cmd/scheduler`, `cmd/agent` | memstore (an in-test fake until Nov 20), a fake `api.Engine`, an `httptest` fake agent | api + config Nov 18; agent binary Nov 23; scheduler on memstore Nov 25 |
| WS2 Raft and recovery | Jingyu Zhang | `internal/state`, `internal/raftstore`, `internal/memstore`, `cmd/checker`, `scripts/fault.sh` | `raft.NewInmemTransport` + `raft.NewInmemStore` | state + memstore Nov 20; raftstore Dec 1; checker + fault scripts Dec 5 |
| WS3 Bench, deploy, observability | Tian Lu | `internal/obs`, `internal/replay`, `cmd/replay`, `cmd/fakegw`, `scripts/`, `analysis/`, `deploy/`, `data/`, `Dockerfile`, `compose.yaml` | `internal/replay/fakegw`, a test server that speaks the SSE format in section 10 | branch `ws3/bench-deploy` (PR #3) Dec 6; `analysis/model.py` open |
| WS4 Data path | Jian Zhang | `internal/sse`, `internal/sim`, `internal/gateway`, `cmd/gateway` | `--static-catalog` file, `httptest` fake agents built on `sse.Writer` | sse Nov 18; sim + gateway on a static catalog Nov 23; live catalog Dec 1 |

Inject time in every package with logic that depends on it (`now func() time.Time`, or `sim.time_scale`), so no test sleeps for real seconds.

### WS1 acceptance tests (Siyue)

- `TestPlaceFewestBindings`, `TestPlaceTieBreakByNodeID`, `TestPlaceNoFreeSlot`
- `TestReconcileAssignsInSeqOrder`, `TestDispatchRetryThenUnassign`, `TestNewLeaderRedispatchesAssigned`
- `TestDetectorMarksLostAfterTimeout`, `TestHeartbeatReleasesUnknownReplica`, `TestHeartbeatUnassignsMissingReady`, `TestFollowerReturns421WithLeader`
- `TestAgentApplyBindingIdempotent`, `TestAgentRejectsOlderGeneration`, `TestAgentReplacesOnNewerGeneration`, `TestAgentGenerateStaleGeneration409`, `TestAgentCancelOnClientDisconnect`
- `TestE2EMemstoreDesiredTwoBecomesReady`: memstore, two agents with a fake engine, `replica_start_ms = 100`; both replicas are `ready` within 5 s.

### WS2 acceptance tests (Jingyu)

- One table-driven `TestApply` case per row of the command table in section 6: every success path and every rejection code.
- `TestApplyDeterministic`: the same command sequence applied twice gives byte-identical JSON.
- `TestCheckInvariantsDetectsEach`: one corrupted state per invariant, each reported.
- `TestRaftElectsLeader`, `TestLeaderFailoverKeepsBindings`, `TestApplyOnFollowerNotLeader`, `TestSnapshotRestoreRoundTrip` (three in-memory nodes).
- `TestLinearizableReadFailsWithoutQuorum`: with two of three nodes stopped, the read returns `no_quorum` or `not_leader` within 2 s.
- A checker test on a recorded JSONL file with known recovery times.

### WS3 acceptance tests (Tian)

- `TestReplayOpenLoopSchedule`: against a slow fake gateway, every send lands within 10 ms of `arrival_s / r`.
- `TestReplayCSVColumnsExact`, `TestReplayOutcomeMapping` (the fake gateway returns each status in section 10), `TestReplayDrainTimeout`.
- Python: `make_window.py --search` reproduces the committed `data/window.csv`; `summarize.py` on a hand-made CSV matches hand-computed numbers; `model.py` prints the pilot row of the table in section 12 unchanged.

**Deployment deliverables (Tian)**

- One image `tide:<git-sha>`: a multi-stage Dockerfile builds every `cmd/` binary into `/usr/local/bin`; the container command selects the process.
- `docker-compose.yml`: services `s1 s2 s3 agent-a agent-b gateway prometheus`, a volume per scheduler for Raft data, `config/tide.local.yaml` mounted read-only.
- `deploy/terraform`: region `us-east-1`, VPC `10.42.0.0/16`, one public subnet `10.42.1.0/24` in `us-east-1a`, one security group (all TCP inside the group; SSH and 9090 only from team IPs given as a variable), seven `t3.small` Amazon Linux 2023 instances with the fixed private IPs in section 3. User data installs Docker, pulls the image from ECR repo `tide`, and runs one process with `--network host` and the `awslogs` driver. Outputs the public IPs into `deploy/hosts.env`.
- With AWS Academy Learner Lab, attach the existing `LabInstanceProfile` (a variable) and create no IAM resources.
- Cost is about 7 × $0.0208 per hour ≈ $0.15 per hour plus storage. Run `terraform destroy` at the end of every session.

### WS4 acceptance tests (Jian)

- `TestSSERoundTrip`
- `TestSimTTFTMatchesFormula`, `TestSimITLWithFourActive`, `TestSimTokenCountEqualsOutput`, `TestSimRejectsAtMaxActive`, `TestSimRejectsOnKVBudget`, `TestSimCancelFreesKV`, `TestSimStopSendsStreamBroken` (all with `time_scale = 0.01`)
- `TestGatewayRandomCoversAllReplicas`, `TestGatewayLeastInflightPicksMin`, `TestGatewayStaleCatalog503`, `TestGatewayEmptyCatalog503`, `TestGatewayFollows421`
- `TestGatewaySeedFlag`: the same `--seed` gives the same sequence of `random` choices for the same requests; a different seed gives a different sequence
- `TestSimLiveCountIncludesIterationInProgress`: with 4 sequences admitted and an iteration running, a fifth `Admit` returns `capacity`
- `TestGatewayStatusMapping` (one case per row of the mapping table in section 10), `TestGatewayDeadlineMidStream`, `TestGatewayNeverRetries`

## 15. Milestones and integration gates

Five gates between Nov 18 and Dec 10, then the report and demo for the Dec 14 final. A gate passes only when its demo runs from a clean checkout of `main`. If the final deadline moves, shift every date by the same amount. Nov 26–29 (Thanksgiving) carries no scheduled work; M2 sits on Dec 1 so that those days are slack.

&#91;embedded content: Integration gates · Nov 18 to Dec 10 (redraw in the live doc)\]

**M0 · Wed Nov 18 · Contracts locked**

- [ ] All four members approve this doc (section 0)
- [ ] Repo skeleton and CI (`go test -race ./...`) green on `main`
- [ ] `internal/api` and `internal/config` merged (Siyue)
- [ ] `internal/sse` merged (Jian)
- [ ] `internal/obs` merged (Tian)
- [ ] `scripts/make_window.py`, `data/window.csv` and `analysis/model.py` committed (Tian; the first two are on `ws3/bench-deploy`)

**M1 · Mon Nov 23 · Data path works**

- [ ] `internal/state` and `internal/memstore` merged by Nov 20 (Jingyu)
- [ ] Compose starts the gateway with `--static-catalog` and two agents, each running one sim replica
- [ ] Replaying the first 50 window requests at r = 0.03 gives a CSV in which every request succeeds
- [ ] Replaying the whole window at r = 0.125 with `random` and seed 42 on the static catalog gives a 429 rate within 3 points of the model's 14.0% (first check of code against model)

**M2 · Tue Dec 1 · Control plane works**

- [ ] Three schedulers on raftstore in compose elect a leader
- [ ] `POST /v1/desired` 2 and then 4: the catalog lists 2 and then 4 ready replicas
- [ ] The gateway runs on the live catalog
- [ ] Manually killing the leader: a new leader within 5 s, bindings unchanged

**M3 · Sat Dec 5 · Recovery, AWS, freeze**

- [ ] Killing an agent re-places its replica on the other node
- [ ] Checker and fault scripts work locally
- [ ] `terraform apply` runs the full stack on 7 EC2 instances; one smoke replay passes; `terraform destroy`
- [ ] Pilot done, `bench.rate_e1` set, tag `v1.1-frozen`

**M4 · Thu Dec 10 · Results**

- [ ] All 27 runs on AWS, with CSVs and metadata committed
- [ ] Fig 1, Fig 2 and the E3 summary generated by `analysis/summarize.py`
- [ ] README: one command starts the system; data source and window documented
- [ ] Code freeze

**Dec 11–14 · Report and demo.** Each owner writes the analysis of their experiment (E1 Tian and Jian, E2 Tian and Siyue, E3 Jingyu and Siyue); final submission Dec 14.

Every Friday: a 30-minute sync to close `SPEC-GAP` items and review the next gate.

## 16. AI handoff prompt

Export this doc as Markdown, attach it to your AI coding tool, and paste the prompt below with your workstream's placeholders filled from the table. The drawings do not survive a Markdown export; the tables beside them carry the same facts.

| Workstream | Sections to read beyond 0, 3, 4, 5, 6 | Mocks until the gate |
| --- | --- | --- |
| WS1 Siyue | 7, 8, 13, 14 (WS1), 15 | in-test fake store, then memstore; fake `api.Engine`; `httptest` fake agent |
| WS2 Jingyu | 7, 12, 13, 14 (WS2), 15 | `raft.NewInmemTransport`, `raft.NewInmemStore` |
| WS3 Tian | 9, 10, 11, 12, 13, 14 (WS3), 15; attach `analysis/model.py` and `scripts/make_window.py` | `internal/replay/fakegw` |
| WS4 Jian | 8, 9, 10, 13, 14 (WS4), 15 | `--static-catalog`; `httptest` fake agents on `sse.Writer` |

```text
You are implementing workstream <WSn: name> of TIDE, a Go 1.22 project.
The attached design doc v1.1 is LOCKED and is the only specification.

Read sections 0, 3, 4, 5 and 6 (the shared contract) and my sections: <sections>.
My packages: <packages from section 14>. Today's integration gate: <M1..M4>.

Rules:
1. Write code only inside my packages. Import internal/api and internal/config
   exactly as given; never redefine, copy or edit them.
2. Do not change any HTTP path, status code, JSON field, config key, CSV column,
   metric name or log msg defined in the doc.
3. Use only the dependencies pinned in section 4.
4. Where the doc is silent, choose the most conservative behavior, add
   // SPEC-GAP(§N): <question> at that spot, and list every SPEC-GAP at the end.
5. Until the gate, build against these mocks: <mocks>. Put fakes in _test.go
   files or under internal/<pkg>/testutil.
6. Inject time (now func() time.Time, or sim.time_scale). No test sleeps more than 1 s.
7. Implement every acceptance test named for my workstream in section 14 and make
   go test -race ./... pass.

Work in this order:
(a) list the types and functions you will create, each mapped to a doc section;
(b) write the tests;
(c) write the implementation;
(d) report what is done, what is still mocked, and every SPEC-GAP.
```
