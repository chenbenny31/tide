// Package testutil holds WS1 agent test fakes. FakeEngine stands in for WS4's
// sim.Engine: it emits one token per TokenDelay and has no cost model.
package testutil

import (
	"sync"
	"time"

	"tide/internal/api"
)

// Engines records every engine a factory built, keyed by replica id, in build order.
type Engines struct {
	mu   sync.Mutex
	byID map[string][]*FakeEngine
}

func (e *Engines) Built(replicaID string) []*FakeEngine {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]*FakeEngine(nil), e.byID[replicaID]...)
}

// NewFactory returns an api.EngineFactory whose engines admit up to maxActive
// sequences and emit one token every tokenDelay.
func NewFactory(tokenDelay time.Duration, maxActive int) (api.EngineFactory, *Engines) {
	reg := &Engines{byID: map[string][]*FakeEngine{}}
	factory := func(replicaID string) api.Engine {
		e := &FakeEngine{tokenDelay: tokenDelay, maxActive: maxActive}
		reg.mu.Lock()
		reg.byID[replicaID] = append(reg.byID[replicaID], e)
		reg.mu.Unlock()
		return e
	}
	return factory, reg
}

type FakeEngine struct {
	tokenDelay time.Duration
	maxActive  int

	mu      sync.Mutex
	live    map[*fakeSeq]bool
	stopped bool
	cancels int
}

func (e *FakeEngine) Admit(req api.GenerateRequest) (api.Sequence, error) {
	if req.InputTokens < 1 || req.OutputTokens < 1 {
		return nil, api.Errf(api.ErrBadRequest, "input and output tokens must be >= 1")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.stopped || len(e.live) >= e.maxActive {
		return nil, api.Errf(api.ErrCapacity, "full")
	}
	if e.live == nil {
		e.live = map[*fakeSeq]bool{}
	}
	s := &fakeSeq{
		eng:       e,
		ch:        make(chan api.SimEvent, req.OutputTokens+1),
		cancelled: make(chan struct{}),
	}
	e.live[s] = true
	go s.emit(req.OutputTokens, e.tokenDelay)
	return s, nil
}

func (e *FakeEngine) Stop() {
	e.mu.Lock()
	e.stopped = true
	seqs := make([]*fakeSeq, 0, len(e.live))
	for s := range e.live {
		seqs = append(seqs, s)
	}
	e.mu.Unlock()
	for _, s := range seqs {
		s.finish(&api.SimEvent{Kind: api.EventError, Code: api.ErrStreamBroken}, false)
	}
}

func (e *FakeEngine) Stats() api.EngineStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return api.EngineStats{Active: len(e.live)}
}

// Stopped reports whether Stop was called.
func (e *FakeEngine) Stopped() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.stopped
}

// Cancels counts sequences ended by Cancel.
func (e *FakeEngine) Cancels() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancels
}

type fakeSeq struct {
	eng       *FakeEngine
	mu        sync.Mutex
	ch        chan api.SimEvent
	closed    bool
	once      sync.Once
	cancelled chan struct{}
}

func (s *fakeSeq) Events() <-chan api.SimEvent { return s.ch }

func (s *fakeSeq) Cancel() {
	s.once.Do(func() {
		close(s.cancelled)
		s.finish(nil, true)
	})
}

func (s *fakeSeq) emit(tokens int, delay time.Duration) {
	for i := 0; i < tokens; i++ {
		select {
		case <-time.After(delay):
		case <-s.cancelled:
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return
		}
		s.ch <- api.SimEvent{Kind: api.EventToken, Index: i}
		s.mu.Unlock()
	}
	s.finish(&api.SimEvent{Kind: api.EventDone, Index: tokens}, false)
}

// finish sends last (if any), closes the channel and frees the sequence, once.
func (s *fakeSeq) finish(last *api.SimEvent, byCancel bool) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	if last != nil {
		s.ch <- *last
	}
	close(s.ch)
	s.closed = true
	s.mu.Unlock()

	s.eng.mu.Lock()
	delete(s.eng.live, s)
	if byCancel {
		s.eng.cancels++
	}
	s.eng.mu.Unlock()
}
