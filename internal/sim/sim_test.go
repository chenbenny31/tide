package sim

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"tide/internal/api"
	"tide/internal/config"
)

// testCfg is the §4 config with time_scale 0.01, as §14 asks.
func testCfg() config.Sim {
	return config.Sim{
		PrefillMsPerToken: 0.06,
		DecodeBaseMs:      20,
		DecodeMsPerSeq:    2,
		MaxActiveSeqs:     4,
		KVBudgetTokens:    12288,
		MaxNewTokens:      1024,
		TimeScale:         0.01,
	}
}

// recorder is a sleepFunc that records every requested iteration time and then
// sleeps for real, so tests can check the cost model exactly.
type recorder struct {
	mu sync.Mutex
	ds []time.Duration
}

func (r *recorder) sleep(d time.Duration, stop <-chan struct{}) bool {
	r.mu.Lock()
	r.ds = append(r.ds, d)
	r.mu.Unlock()
	return realSleep(d, stop)
}

func (r *recorder) durations() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Duration(nil), r.ds...)
}

func scaled(ms float64) time.Duration {
	return time.Duration(ms * 0.01 * float64(time.Millisecond))
}

func admit(t *testing.T, e api.Engine, in, out int) api.Sequence {
	t.Helper()
	s, err := e.Admit(api.GenerateRequest{RequestID: "x", InputTokens: in, OutputTokens: out})
	if err != nil {
		t.Fatalf("Admit(%d, %d): %v", in, out, err)
	}
	return s
}

// drain reads every event until the channel closes, with a timeout.
func drain(t *testing.T, s api.Sequence) []api.SimEvent {
	t.Helper()
	var evs []api.SimEvent
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-s.Events():
			if !ok {
				return evs
			}
			evs = append(evs, ev)
		case <-timeout:
			t.Fatalf("sequence did not finish; got %d events", len(evs))
		}
	}
}

func wantCode(t *testing.T, err error, code api.ErrorCode) {
	t.Helper()
	if api.CodeOf(err) != code {
		t.Fatalf("err = %v, want code %s", err, code)
	}
}

// wantPrefix checks the reason prefix the agent reads from a capacity error.
func wantPrefix(t *testing.T, err error, prefix string) {
	t.Helper()
	var ae *api.Error
	if !errors.As(err, &ae) || !strings.HasPrefix(ae.Message, prefix) {
		t.Fatalf("err = %v, want message starting with %q", err, prefix)
	}
}

// §9 worked example: 1,000 input and 3 output tokens on an idle replica.
// Iteration 1 = 60 + 20 + 2 = 82 ms (TTFT), then 22 ms per token.
func TestSimTTFTMatchesFormula(t *testing.T) {
	rec := &recorder{}
	e := newEngine("r-0001", testCfg(), rec.sleep)
	s := admit(t, e, 1000, 3)
	start := time.Now()
	e.start()
	defer e.Stop()

	first := <-s.Events()
	ttft := time.Since(start)
	if first.Kind != api.EventToken || first.Index != 0 {
		t.Fatalf("first event %+v", first)
	}
	drain(t, s)

	want := []time.Duration{scaled(82), scaled(22), scaled(22)}
	got := rec.durations()
	if len(got) != len(want) {
		t.Fatalf("iterations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("iteration %d = %v, want %v", i, got[i], want[i])
		}
	}
	if ttft < scaled(82) {
		t.Fatalf("observed TTFT %v shorter than the modelled %v", ttft, scaled(82))
	}
}

// With 4 sequences decoding, ITL = b0 + b1*4 = 28 ms.
func TestSimITLWithFourActive(t *testing.T) {
	rec := &recorder{}
	e := newEngine("r-0001", testCfg(), rec.sleep)
	seqs := make([]api.Sequence, 4)
	for i := range seqs {
		seqs[i] = admit(t, e, 100, 3)
	}
	e.start()
	defer e.Stop()
	for _, s := range seqs {
		drain(t, s)
	}

	// Iteration 1 prefills all four: 0.06*400 + 20 + 2*4 = 52 ms; then 28 ms each.
	want := []time.Duration{scaled(52), scaled(28), scaled(28)}
	got := rec.durations()
	if len(got) != len(want) {
		t.Fatalf("iterations = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("iteration %d = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestSimTokenCountEqualsOutput(t *testing.T) {
	e := New("r-0007", testCfg())
	defer e.Stop()

	outs := []int{1, 2, 17, 64}
	seqs := make([]api.Sequence, len(outs))
	for i, out := range outs {
		seqs[i] = admit(t, e, 50, out)
	}
	for i, s := range seqs {
		evs := drain(t, s)
		if len(evs) != outs[i]+1 {
			t.Fatalf("seq %d: %d events, want %d tokens + done", i, len(evs), outs[i])
		}
		for j, ev := range evs[:outs[i]] {
			if ev.Kind != api.EventToken || ev.Index != j {
				t.Fatalf("seq %d event %d = %+v", i, j, ev)
			}
		}
		if last := evs[outs[i]]; last.Kind != api.EventDone || last.Index != outs[i] {
			t.Fatalf("seq %d final event = %+v", i, last)
		}
	}
	if st := e.Stats(); st != (api.EngineStats{}) {
		t.Fatalf("stats after all done = %+v, want zero", st)
	}
}

// Sequences admitted while an iteration sleeps join at the next boundary and
// pay their prefill there.
func TestSimJoinsAtNextIteration(t *testing.T) {
	gate := make(chan time.Duration)
	release := make(chan struct{})
	sleep := func(d time.Duration, stop <-chan struct{}) bool {
		gate <- d
		select {
		case <-release:
			return true
		case <-stop:
			return false
		}
	}
	e := newEngine("r-0001", testCfg(), sleep)
	e.start()
	defer e.Stop()

	a := admit(t, e, 1000, 2)
	if d := <-gate; d != scaled(82) {
		t.Fatalf("iteration 1 = %v, want %v", d, scaled(82))
	}
	b := admit(t, e, 500, 1) // arrives during iteration 1
	release <- struct{}{}
	// Iteration 2: A = {a}, J = {b}: 0.06*500 + 20 + 2*2 = 54 ms.
	if d := <-gate; d != scaled(54) {
		t.Fatalf("iteration 2 = %v, want %v", d, scaled(54))
	}
	release <- struct{}{}
	if evs := drain(t, a); len(evs) != 3 {
		t.Fatalf("a: %v", evs)
	}
	if evs := drain(t, b); len(evs) != 2 || evs[0].Index != 0 {
		t.Fatalf("b: %v", evs)
	}
}

func TestSimRejectsAtMaxActive(t *testing.T) {
	e := New("r-0001", testCfg())
	defer e.Stop()
	for i := 0; i < 4; i++ {
		admit(t, e, 10, 1000)
	}
	_, err := e.Admit(api.GenerateRequest{RequestID: "x", InputTokens: 10, OutputTokens: 1})
	wantCode(t, err, api.ErrCapacity)
	wantPrefix(t, err, "max_active:")
	if st := e.Stats(); st.Active != 4 {
		t.Fatalf("active = %d, want 4", st.Active)
	}
}

func TestSimRejectsOnKVBudget(t *testing.T) {
	e := New("r-0001", testCfg())
	defer e.Stop()
	// Each reserves input + max_new_tokens(1024) = 4096 + 1024 = 5120 KV tokens.
	admit(t, e, 4096, 1000)
	admit(t, e, 4096, 1000)
	if st := e.Stats(); st.KVReservedTokens != 10240 {
		t.Fatalf("reserved = %d, want 10240", st.KVReservedTokens)
	}
	// 10240 + 2048 = 12288 fits exactly; one token more does not.
	_, err := e.Admit(api.GenerateRequest{RequestID: "x", InputTokens: 1025, OutputTokens: 1})
	wantCode(t, err, api.ErrCapacity)
	wantPrefix(t, err, "kv_budget:")
	s, err := e.Admit(api.GenerateRequest{RequestID: "y", InputTokens: 1024, OutputTokens: 1})
	if err != nil {
		t.Fatalf("exact fit rejected: %v", err)
	}
	drain(t, s)
}

func TestSimCancelFreesKV(t *testing.T) {
	e := New("r-0001", testCfg())
	defer e.Stop()
	keep := admit(t, e, 100, 1000)
	s := admit(t, e, 4000, 1000)
	if st := e.Stats(); st.Active != 2 || st.KVReservedTokens != 1124+5024 {
		t.Fatalf("before cancel: %+v", st)
	}
	s.Cancel()
	if st := e.Stats(); st.Active != 1 || st.KVReservedTokens != 1124 {
		t.Fatalf("after cancel: %+v, want KV freed at once", st)
	}
	s.Cancel() // idempotent
	if st := e.Stats(); st.Active != 1 || st.KVReservedTokens != 1124 {
		t.Fatalf("after second cancel: %+v", st)
	}
	// The channel is closed; at most the tokens emitted before Cancel remain.
	for ev := range s.Events() {
		if ev.Kind != api.EventToken {
			t.Fatalf("event after cancel: %+v", ev)
		}
	}
	keep.Cancel()
	if st := e.Stats(); st != (api.EngineStats{}) {
		t.Fatalf("after all cancelled: %+v", st)
	}
}

func TestSimCancelAfterDoneIsNoop(t *testing.T) {
	e := New("r-0001", testCfg())
	defer e.Stop()
	s := admit(t, e, 10, 1)
	drain(t, s)
	s.Cancel()
	if st := e.Stats(); st != (api.EngineStats{}) {
		t.Fatalf("stats = %+v, want zero (no double free)", st)
	}
}

func TestSimStopSendsStreamBroken(t *testing.T) {
	e := New("r-0001", testCfg())
	seqs := []api.Sequence{admit(t, e, 100, 1000), admit(t, e, 200, 1000)}
	e.Stop()
	e.Stop() // idempotent
	for i, s := range seqs {
		evs := drain(t, s)
		if len(evs) == 0 {
			t.Fatalf("seq %d: no events", i)
		}
		last := evs[len(evs)-1]
		if last.Kind != api.EventError || last.Code != api.ErrStreamBroken {
			t.Fatalf("seq %d last event = %+v, want error stream_broken", i, last)
		}
		for _, ev := range evs[:len(evs)-1] {
			if ev.Kind != api.EventToken {
				t.Fatalf("seq %d: unexpected %+v before the error", i, ev)
			}
		}
	}
	if st := e.Stats(); st != (api.EngineStats{}) {
		t.Fatalf("stats after stop = %+v", st)
	}
	_, err := e.Admit(api.GenerateRequest{RequestID: "x", InputTokens: 1, OutputTokens: 1})
	wantCode(t, err, api.ErrCapacity)
	wantPrefix(t, err, "stopped:")
}

func TestSimAdmitValidation(t *testing.T) {
	e := New("r-0001", testCfg())
	defer e.Stop()
	for name, req := range map[string]api.GenerateRequest{
		"zero input":          {InputTokens: 0, OutputTokens: 1},
		"zero output":         {InputTokens: 1, OutputTokens: 0},
		"output over default": {InputTokens: 1, OutputTokens: 1025},
		"output over max_new": {InputTokens: 1, OutputTokens: 9, MaxNewTokens: 8},
		"max_new over config": {InputTokens: 1, OutputTokens: 1, MaxNewTokens: 2048},
		"negative max_new":    {InputTokens: 1, OutputTokens: 1, MaxNewTokens: -1},
	} {
		if _, err := e.Admit(req); api.CodeOf(err) != api.ErrBadRequest {
			t.Errorf("%s: err = %v, want bad_request", name, err)
		}
	}
	// An explicit max_new_tokens shrinks the KV reservation.
	s, err := e.Admit(api.GenerateRequest{InputTokens: 10, OutputTokens: 4, MaxNewTokens: 8})
	if err != nil {
		t.Fatal(err)
	}
	if st := e.Stats(); st.KVReservedTokens != 18 {
		t.Fatalf("reserved = %d, want 18", st.KVReservedTokens)
	}
	drain(t, s)
}

func TestSimFactoryBuildsIndependentEngines(t *testing.T) {
	f := NewFactory(testCfg())
	a, b := f("r-0001"), f("r-0002")
	defer a.Stop()
	defer b.Stop()
	for i := 0; i < 4; i++ {
		admit(t, a, 10, 1000)
	}
	s := admit(t, b, 10, 1) // b is unaffected by a being full
	drain(t, s)
}

// Concurrent admits, cancels and a Stop must not race (run under -race).
func TestSimConcurrentUse(t *testing.T) {
	e := New("r-0001", testCfg())
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			s, err := e.Admit(api.GenerateRequest{InputTokens: 10, OutputTokens: 3})
			if err != nil {
				return
			}
			if i%3 == 0 {
				s.Cancel()
			}
			for range s.Events() {
			}
		}(i)
	}
	wg.Wait()
	e.Stop()
	if st := e.Stats(); st != (api.EngineStats{}) {
		t.Fatalf("stats = %+v", st)
	}
}
