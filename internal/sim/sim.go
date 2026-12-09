// Package sim is TIDE's simulated replica engine (design doc §9).
//
// Each replica is one Engine running continuous batching with a fixed cost
// model. It runs no model weights: it sleeps for the modelled iteration time and
// emits numbered tokens. One iteration over n live sequences, of which the set J
// joined since the last iteration, takes
//
//	t_iter = a * sum(input_s for s in J) + b0 + b1 * n     (milliseconds)
//
// multiplied by sim.time_scale. The constants come from config and are NOT
// calibrated against a real GPU.
package sim

import (
	"sync"
	"time"

	"tide/internal/api"
	"tide/internal/config"
)

// sleepFunc waits for d or until stop is closed. It returns false if stop won.
// Tests replace it to observe or gate iteration times.
type sleepFunc func(d time.Duration, stop <-chan struct{}) bool

func realSleep(d time.Duration, stop <-chan struct{}) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-stop:
		return false
	}
}

// Engine implements api.Engine.
type Engine struct {
	id    string
	cfg   config.Sim
	scale float64
	sleep sleepFunc

	wake chan struct{} // buffered 1: "joining may be non-empty"
	stop chan struct{} // closed by Stop
	done chan struct{} // closed when the loop exits

	mu       sync.Mutex
	joining  []*sequence
	active   []*sequence
	iter     []*sequence // J: taken from joining for the iteration in progress
	live     int         // admitted, not yet finished or cancelled
	reserved int         // KV tokens reserved by live sequences
	stopped  bool
}

// sequence implements api.Sequence. All mutable fields are guarded by eng.mu.
type sequence struct {
	eng     *Engine
	input   int
	output  int
	need    int // KV tokens reserved
	ch      chan api.SimEvent
	emitted int
	closed  bool // channel closed: done, error, or cancelled
}

var (
	_ api.Engine   = (*Engine)(nil)
	_ api.Sequence = (*sequence)(nil)
)

// New returns a running engine for one replica.
func New(replicaID string, cfg config.Sim) *Engine {
	e := newEngine(replicaID, cfg, realSleep)
	e.start()
	return e
}

// NewFactory returns the factory the agent uses to build one engine per replica.
func NewFactory(cfg config.Sim) api.EngineFactory {
	return func(replicaID string) api.Engine { return New(replicaID, cfg) }
}

func newEngine(replicaID string, cfg config.Sim, sleep sleepFunc) *Engine {
	scale := cfg.TimeScale
	if scale <= 0 {
		// SPEC-GAP(§4): time_scale 0 is not defined; treat a missing value as real time.
		scale = 1
	}
	return &Engine{
		id:    replicaID,
		cfg:   cfg,
		scale: scale,
		sleep: sleep,
		wake:  make(chan struct{}, 1),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
}

func (e *Engine) start() { go e.loop() }

// Admit validates req and reserves capacity. It never blocks and there is no
// waiting queue: a full engine answers capacity at once. A capacity error's
// message starts with "max_active:", "kv_budget:" or "stopped:" so the agent can
// label tide_agent_admission_rejects_total without guessing.
func (e *Engine) Admit(req api.GenerateRequest) (api.Sequence, error) {
	maxNew := req.MaxNewTokens
	if maxNew == 0 {
		maxNew = e.cfg.MaxNewTokens
	}
	switch {
	case req.InputTokens < 1:
		return nil, api.Errf(api.ErrBadRequest, "input_tokens %d < 1", req.InputTokens)
	case maxNew < 1 || maxNew > e.cfg.MaxNewTokens:
		return nil, api.Errf(api.ErrBadRequest, "max_new_tokens %d outside [1, %d]", maxNew, e.cfg.MaxNewTokens)
	case req.OutputTokens < 1 || req.OutputTokens > maxNew:
		return nil, api.Errf(api.ErrBadRequest, "output_tokens %d outside [1, %d]", req.OutputTokens, maxNew)
	}
	need := req.InputTokens + maxNew

	e.mu.Lock()
	defer e.mu.Unlock()
	switch {
	case e.stopped:
		return nil, api.Errf(api.ErrCapacity, "stopped: replica %s", e.id)
	case e.live >= e.cfg.MaxActiveSeqs:
		return nil, api.Errf(api.ErrCapacity, "max_active: %d sequences", e.live)
	case e.reserved+need > e.cfg.KVBudgetTokens:
		return nil, api.Errf(api.ErrCapacity, "kv_budget: %d reserved + %d needed > %d",
			e.reserved, need, e.cfg.KVBudgetTokens)
	}
	s := &sequence{
		eng:    e,
		input:  req.InputTokens,
		output: req.OutputTokens,
		need:   need,
		// output tokens + one final event: the engine never blocks on a slow reader.
		ch: make(chan api.SimEvent, req.OutputTokens+1),
	}
	e.reserved += need
	e.live++
	e.joining = append(e.joining, s)
	select {
	case e.wake <- struct{}{}:
	default:
	}
	return s, nil
}

// Stop ends every live sequence with error stream_broken, frees all KV and
// stops the loop. Admit after Stop answers capacity. Idempotent.
func (e *Engine) Stop() {
	e.mu.Lock()
	if e.stopped {
		e.mu.Unlock()
		<-e.done
		return
	}
	e.stopped = true
	for _, s := range append(append(e.active, e.joining...), e.iter...) {
		if !s.closed {
			s.ch <- api.SimEvent{Kind: api.EventError, Code: api.ErrStreamBroken}
			s.closeLocked()
		}
	}
	e.active, e.joining, e.iter = nil, nil, nil
	close(e.stop)
	e.mu.Unlock()
	<-e.done
}

// Stats returns the live sequence count (active and joining) and reserved KV.
func (e *Engine) Stats() api.EngineStats {
	e.mu.Lock()
	defer e.mu.Unlock()
	return api.EngineStats{Active: e.live, KVReservedTokens: e.reserved}
}

func (s *sequence) Events() <-chan api.SimEvent { return s.ch }

// Cancel frees the sequence's KV at once and closes its channel without further
// events. The loop drops it at the next iteration boundary. Idempotent, and a
// no-op once the sequence has finished.
func (s *sequence) Cancel() {
	s.eng.mu.Lock()
	defer s.eng.mu.Unlock()
	if !s.closed {
		s.closeLocked()
	}
}

// closeLocked closes the channel and releases the sequence's capacity. Caller
// holds eng.mu and has checked !s.closed.
func (s *sequence) closeLocked() {
	s.closed = true
	close(s.ch)
	s.eng.reserved -= s.need
	s.eng.live--
}

// iterTime is the cost model of §9 for one iteration, before time_scale.
func iterTime(cfg config.Sim, joinInput, n int) time.Duration {
	ms := cfg.PrefillMsPerToken*float64(joinInput) + cfg.DecodeBaseMs + cfg.DecodeMsPerSeq*float64(n)
	return time.Duration(ms * float64(time.Millisecond))
}

func (e *Engine) loop() {
	defer close(e.done)
	for {
		// 1-2. Wait for work, then take all of joining as J and the live active set as A.
		e.mu.Lock()
		if e.stopped {
			e.mu.Unlock()
			return
		}
		joined := liveOnly(e.joining)
		e.joining = nil
		e.iter = joined // J: live for Stop until the iteration ends
		e.active = liveOnly(e.active)
		if len(joined) == 0 && len(e.active) == 0 {
			e.mu.Unlock()
			select {
			case <-e.wake:
				continue
			case <-e.stop:
				return
			}
		}
		joinInput := 0
		for _, s := range joined {
			joinInput += s.input
		}
		n := len(e.active) + len(joined)
		e.mu.Unlock()

		// 3. Sleep for the modelled time without holding the lock.
		d := time.Duration(float64(iterTime(e.cfg, joinInput, n)) * e.scale)
		if !e.sleep(d, e.stop) {
			return
		}

		// 4. Every live sequence in A and J emits one token; finished ones emit done.
		e.mu.Lock()
		if e.stopped {
			e.mu.Unlock()
			return
		}
		next := e.active[:0]
		for _, s := range append(e.active, joined...) {
			if s.closed {
				continue // cancelled during the sleep
			}
			s.ch <- api.SimEvent{Kind: api.EventToken, Index: s.emitted}
			s.emitted++
			if s.emitted == s.output {
				s.ch <- api.SimEvent{Kind: api.EventDone, Index: s.output}
				s.closeLocked()
				continue
			}
			next = append(next, s)
		}
		// 5. Sequences admitted during the sleep are still in e.joining for the next round.
		e.active = next
		e.iter = nil
		e.mu.Unlock()
	}
}

func liveOnly(in []*sequence) []*sequence {
	out := in[:0]
	for _, s := range in {
		if !s.closed {
			out = append(out, s)
		}
	}
	return out
}
