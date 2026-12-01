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
	RequestID   string `json:"request_id"`
	InputTokens int    `json:"input_tokens"`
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
