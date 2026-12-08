package memstore

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"tide/internal/api"
	"tide/internal/state"
)

func setDesired(n int) api.Command {
	return api.Command{Type: api.CmdSetDesired, SetDesired: &api.SetDesiredCmd{Replicas: n}}
}

func TestStartsAsLeader(t *testing.T) {
	s := New()
	if !s.IsLeader() {
		t.Fatal("new store must be leader")
	}
	select {
	case v := <-s.LeaderCh():
		if !v {
			t.Fatal("first LeaderCh value must be true")
		}
	default:
		t.Fatal("LeaderCh must already hold true")
	}
	_, info := s.LocalState()
	if info.Role != "leader" || info.LeaderID != SchedulerID || info.Term != 1 {
		t.Fatalf("info = %+v", info)
	}
}

func TestApplyAndRead(t *testing.T) {
	s := New()
	ctx := context.Background()
	res, err := s.Apply(ctx, setDesired(2))
	if err != nil || !res.OK || len(res.Created) != 2 {
		t.Fatalf("apply = %+v, %v", res, err)
	}
	res, err = s.Apply(ctx, setDesired(1))
	if err != nil || res.OK || res.Code != api.ErrScaleDownUnsupported {
		t.Fatalf("rejection must be a result, not an error: %+v, %v", res, err)
	}
	st, info, err := s.LinearizableRead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Desired != 2 || len(st.Replicas) != 2 || info.AppliedIndex != 2 {
		t.Fatalf("state %+v info %+v", st, info)
	}
}

func TestReadsAreDeepCopies(t *testing.T) {
	s := New()
	if _, err := s.Apply(context.Background(), setDesired(1)); err != nil {
		t.Fatal(err)
	}
	st, _ := s.LocalState()
	delete(st.Replicas, "r-0001")
	again, _ := s.LocalState()
	if _, ok := again.Replicas["r-0001"]; !ok {
		t.Fatal("mutating a returned state changed the store")
	}
}

func TestSetLeaderFalseReturnsNotLeader(t *testing.T) {
	s := New()
	<-s.LeaderCh()
	s.SetLeader(false)
	if v := <-s.LeaderCh(); v {
		t.Fatal("want false on LeaderCh")
	}
	ctx := context.Background()
	if _, err := s.Apply(ctx, setDesired(1)); api.CodeOf(err) != api.ErrNotLeader {
		t.Fatalf("Apply err = %v, want not_leader", err)
	}
	if _, _, err := s.LinearizableRead(ctx); api.CodeOf(err) != api.ErrNotLeader {
		t.Fatalf("LinearizableRead err = %v, want not_leader", err)
	}
	if _, info := s.LocalState(); info.Role != "follower" || info.LeaderID != "" {
		t.Fatalf("info = %+v", info)
	}

	s.SetLeader(true)
	if v := <-s.LeaderCh(); !v {
		t.Fatal("want true on LeaderCh")
	}
	if _, info := s.LocalState(); info.Term != 2 {
		t.Fatalf("term = %d, want 2 after re-election", info.Term)
	}
	if _, err := s.Apply(ctx, setDesired(1)); err != nil {
		t.Fatal(err)
	}
}

func TestCancelledContext(t *testing.T) {
	s := New()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := s.Apply(ctx, setDesired(1)); api.CodeOf(err) != api.ErrNoQuorum {
		t.Fatalf("err = %v, want no_quorum", err)
	}
}

func TestClose(t *testing.T) {
	s := New()
	<-s.LeaderCh()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal("Close must be idempotent")
	}
	if v := <-s.LeaderCh(); v {
		t.Fatal("want false on LeaderCh after Close")
	}
	if s.IsLeader() {
		t.Fatal("closed store is not leader")
	}
	if _, info := s.LocalState(); info.Role != "shutdown" {
		t.Fatalf("role = %s", info.Role)
	}
}

func TestConcurrentUse(t *testing.T) {
	s := New()
	ctx := context.Background()
	for i := 0; i < 4; i++ {
		reg := api.Command{Type: api.CmdRegisterNode, RegisterNode: &api.RegisterNodeCmd{
			NodeID: fmt.Sprintf("node-%d", i), Addr: "x:1", Slots: 2}}
		if _, err := s.Apply(ctx, reg); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 1; i <= 50; i++ {
				_, _ = s.Apply(ctx, setDesired(i))
				_, _ = s.Apply(ctx, api.Command{Type: api.CmdAssign, Assign: &api.AssignCmd{
					ReplicaID: api.ReplicaIDFor(1 + (i+w)%8), NodeID: fmt.Sprintf("node-%d", w%4), Slot: i % 2}})
				st, _, _ := s.LinearizableRead(ctx)
				if v := state.CheckInvariants(st); len(v) != 0 {
					t.Errorf("invariants: %v", v)
					return
				}
				s.IsLeader()
			}
		}(w)
	}
	wg.Wait()
}
