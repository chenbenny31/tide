// Package raftstore is the real api.Store: three schedulers replicate the
// cluster state with hashicorp/raft (design doc §6).
//
// How it works, in short:
//   - Apply turns a Command into JSON and appends it to the Raft log.
//     Once a quorum has the entry, every scheduler runs state.Apply on it.
//   - LinearizableRead asks a quorum "am I still leader?" (VerifyLeader), waits
//     for everything committed to be applied (Barrier), then copies the state.
//   - LocalState just copies this scheduler's state, with no network call.
//
// cmd/scheduler only needs:
//
//	store, err := raftstore.New(cfg, id, log)
//	if err != nil { ... }
//	defer store.Close()
//	sched := scheduler.New(cfg, id, store, log)
package raftstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"tide/internal/api"
	"tide/internal/config"
)

type Store struct {
	id           string
	httpOf       map[string]string // scheduler id -> http address, for leader_http
	applyTimeout time.Duration
	raft         *raft.Raft
	fsm          *fsm
	notifyCh     chan bool // raft.Config.NotifyCh, returned by LeaderCh
	transport    raft.Transport
	closers      []io.Closer // bolt store, closed in Close
}

var _ api.Store = (*Store)(nil)

// backend is what New builds from the config and what tests replace with
// in-memory versions (raft.NewInmemTransport, raft.NewInmemStore).
type backend struct {
	logs      raft.LogStore
	stable    raft.StableStore
	snaps     raft.SnapshotStore
	transport raft.Transport
	closers   []io.Closer
}

// New starts scheduler id's Raft node from the config file (§6):
//   - log and stable store: <data_dir>/<id>/raft.db (bolt)
//   - snapshots: <data_dir>/<id>, keeping scheduler.raft.retain_snapshots
//   - transport: TCP, binds 0.0.0.0:<raft port>, advertises the config raft address
func New(cfg config.Config, id string, log *slog.Logger) (*Store, error) {
	me, ok := cfg.SchedulerByID(id)
	if !ok {
		return nil, fmt.Errorf("raftstore: scheduler %q is not in cluster.schedulers", id)
	}
	dir := filepath.Join(cfg.Scheduler.DataDir, id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("raftstore: %w", err)
	}
	bolt, err := raftboltdb.NewBoltStore(filepath.Join(dir, "raft.db"))
	if err != nil {
		return nil, fmt.Errorf("raftstore: open bolt: %w", err)
	}
	retain := cfg.Scheduler.Raft.RetainSnapshots
	if retain < 1 {
		retain = 2
	}
	snaps, err := raft.NewFileSnapshotStore(dir, retain, os.Stderr)
	if err != nil {
		bolt.Close()
		return nil, fmt.Errorf("raftstore: snapshots: %w", err)
	}
	transport, err := newTCPTransport(me.Raft)
	if err != nil {
		bolt.Close()
		return nil, err
	}
	return newStore(cfg, id, log, backend{
		logs: bolt, stable: bolt, snaps: snaps, transport: transport,
		closers: []io.Closer{bolt},
	})
}

// newTCPTransport listens on every interface at the port of raftAddr and tells
// the other schedulers to reach us at raftAddr. This works with compose
// hostnames (s1:9101) and with EC2 IPs alike.
func newTCPTransport(raftAddr string) (raft.Transport, error) {
	_, port, err := net.SplitHostPort(raftAddr)
	if err != nil {
		return nil, fmt.Errorf("raftstore: bad raft address %q: %w", raftAddr, err)
	}
	advertise, err := net.ResolveTCPAddr("tcp", raftAddr)
	if err != nil {
		return nil, fmt.Errorf("raftstore: resolve %q: %w", raftAddr, err)
	}
	t, err := raft.NewTCPTransport("0.0.0.0:"+port, advertise, 3, 10*time.Second, os.Stderr)
	if err != nil {
		return nil, fmt.Errorf("raftstore: listen %s: %w", raftAddr, err)
	}
	return t, nil
}

func newStore(cfg config.Config, id string, log *slog.Logger, b backend) (*Store, error) {
	if log == nil {
		log = slog.Default()
	}
	s := &Store{
		id:           id,
		httpOf:       map[string]string{},
		applyTimeout: cfg.Scheduler.ApplyTimeout(),
		fsm:          newFSM(),
		notifyCh:     make(chan bool, 16),
		transport:    b.transport,
		closers:      b.closers,
	}
	if s.applyTimeout <= 0 {
		s.applyTimeout = 5 * time.Second
	}
	var servers []raft.Server
	for _, p := range cfg.Cluster.Schedulers {
		s.httpOf[p.ID] = p.HTTP
		servers = append(servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.Raft)})
	}

	// Raft settings: ServerID = scheduler id, timeouts from scheduler.raft.*
	r := cfg.Scheduler.Raft
	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(id)
	rc.NotifyCh = s.notifyCh
	setMs(&rc.HeartbeatTimeout, r.HeartbeatTimeoutMs)
	setMs(&rc.ElectionTimeout, r.ElectionTimeoutMs)
	setMs(&rc.LeaderLeaseTimeout, r.LeaderLeaseTimeoutMs)
	setMs(&rc.CommitTimeout, r.CommitTimeoutMs)
	if r.SnapshotIntervalS > 0 {
		rc.SnapshotInterval = r.SnapshotInterval()
	}
	if r.SnapshotThreshold > 0 {
		rc.SnapshotThreshold = uint64(r.SnapshotThreshold)
	}
	rc.Logger = hclog.New(&hclog.LoggerOptions{
		Name: "raft", Level: hclog.Warn, Output: os.Stderr, JSONFormat: true,
	})

	hasState, err := raft.HasExistingState(b.logs, b.stable, b.snaps)
	if err != nil {
		s.closeAll()
		return nil, fmt.Errorf("raftstore: %w", err)
	}
	s.raft, err = raft.NewRaft(rc, s.fsm, b.logs, b.stable, b.snaps, b.transport)
	if err != nil {
		s.closeAll()
		return nil, fmt.Errorf("raftstore: start raft: %w", err)
	}

	// Bootstrap: on a brand-new cluster only s1 (the first scheduler in the
	// config) calls BootstrapCluster. s2 and s3 wait to be contacted.
	if !hasState && len(servers) > 0 && id == string(servers[0].ID) {
		err := s.raft.BootstrapCluster(raft.Configuration{Servers: servers}).Error()
		if err != nil && !errors.Is(err, raft.ErrCantBootstrap) {
			s.Close()
			return nil, fmt.Errorf("raftstore: bootstrap: %w", err)
		}
		log.Info("raft_bootstrapped", "servers", len(servers))
	}
	return s, nil
}

// ---------- api.Store ----------

func (s *Store) Apply(ctx context.Context, cmd api.Command) (api.ApplyResult, error) {
	if !s.IsLeader() {
		return api.ApplyResult{}, s.notLeader()
	}
	data, err := json.Marshal(cmd)
	if err != nil {
		return api.ApplyResult{}, api.Errf(api.ErrBadRequest, "encode command: %v", err)
	}
	f := s.raft.Apply(data, s.applyTimeout)
	if err := s.wait(ctx, f, s.applyTimeout); err != nil {
		return api.ApplyResult{}, err
	}
	res, ok := f.Response().(api.ApplyResult)
	if !ok {
		return api.ApplyResult{}, api.Errf(api.ErrBadRequest, "unexpected apply response %T", f.Response())
	}
	return res, nil
}

func (s *Store) LinearizableRead(ctx context.Context) (api.ClusterState, api.RaftInfo, error) {
	if !s.IsLeader() {
		return api.ClusterState{}, api.RaftInfo{}, s.notLeader()
	}
	// 1. confirm leadership with a quorum, within 1 s
	if err := s.wait(ctx, s.raft.VerifyLeader(), time.Second); err != nil {
		return api.ClusterState{}, api.RaftInfo{}, err
	}
	// 2. wait until every committed entry is applied here
	if err := s.wait(ctx, s.raft.Barrier(s.applyTimeout), s.applyTimeout); err != nil {
		return api.ClusterState{}, api.RaftInfo{}, err
	}
	// 3. deep copy
	st, info := s.LocalState()
	return st, info, nil
}

func (s *Store) LocalState() (api.ClusterState, api.RaftInfo) {
	st, applied := s.fsm.copyState()
	return st, s.info(applied)
}

func (s *Store) IsLeader() bool { return s.raft.State() == raft.Leader }

// LeaderCh is raft.Config.NotifyCh (buffer 16), as §6 asks; not raft.LeaderCh().
func (s *Store) LeaderCh() <-chan bool { return s.notifyCh }

func (s *Store) Close() error {
	err := s.raft.Shutdown().Error()
	s.closeAll()
	return err
}

// ---------- helpers ----------

// wait blocks on a Raft future for at most limit (or until ctx ends) and maps
// its error to the §6 codes:
//
//	ErrNotLeader, ErrLeadershipLost -> not_leader
//	timeout or anything else        -> no_quorum
func (s *Store) wait(ctx context.Context, f raft.Future, limit time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	timer := time.NewTimer(limit)
	defer timer.Stop()
	select {
	case err := <-done:
		switch {
		case err == nil:
			return nil
		case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrLeadershipLost):
			return s.notLeader()
		default:
			return api.Errf(api.ErrNoQuorum, "raft: %v", err)
		}
	case <-timer.C:
		return api.Errf(api.ErrNoQuorum, "no quorum within %s", limit)
	case <-ctx.Done():
		return api.Errf(api.ErrNoQuorum, "gave up: %v", ctx.Err())
	}
}

func (s *Store) notLeader() error {
	_, leader := s.raft.LeaderWithID()
	return api.Errf(api.ErrNotLeader, "not leader (leader is %q)", leader)
}

func (s *Store) info(applied uint64) api.RaftInfo {
	_, leaderID := s.raft.LeaderWithID()
	term, _ := strconv.ParseUint(s.raft.Stats()["term"], 10, 64)
	return api.RaftInfo{
		SchedulerID:  s.id,
		Role:         strings.ToLower(s.raft.State().String()), // leader | follower | candidate | shutdown
		Term:         term,
		LeaderID:     string(leaderID),
		LeaderHTTP:   s.httpOf[string(leaderID)],
		CommitIndex:  s.raft.CommitIndex(),
		AppliedIndex: applied,
	}
}

// closeAll closes the transport (frees the raft port) and the bolt store.
// It also runs when New fails part way.
func (s *Store) closeAll() {
	if c, ok := s.transport.(io.Closer); ok {
		c.Close()
	}
	s.transport = nil
	for _, c := range s.closers {
		c.Close()
	}
	s.closers = nil
}

func setMs(d *time.Duration, ms int) {
	if ms > 0 {
		*d = time.Duration(ms) * time.Millisecond
	}
}
