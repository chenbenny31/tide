package replay

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"tide/internal/api"
	"tide/internal/replay/fakegw"
)

// ---------- trace ----------

func TestReadTraceAnyColumnOrderExtraColumnsSortedAndShifted(t *testing.T) {
	in := "output_tokens,arrival_s,extra,request_id,input_tokens\n" +
		"10,5.5,x,b,100\n" +
		"20,2.0,y,a,200\n" +
		"30,5.5,z,c,300\n"
	rows, err := ReadTrace(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	want := []TraceRow{
		{"a", 0, 200, 20},
		{"b", 3.5, 100, 10}, // tie with c keeps file order
		{"c", 3.5, 300, 30},
	}
	if fmt.Sprint(rows) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", rows, want)
	}
}

func TestReadTraceRejectsBadInput(t *testing.T) {
	cases := map[string]string{
		"missing column": "request_id,arrival_s,input_tokens\na,0,1\n",
		"duplicate id":   "request_id,arrival_s,input_tokens,output_tokens\na,0,1,1\na,1,1,1\n",
		"negative time":  "request_id,arrival_s,input_tokens,output_tokens\na,-1,1,1\n",
		"zero tokens":    "request_id,arrival_s,input_tokens,output_tokens\na,0,0,1\n",
		"not a number":   "request_id,arrival_s,input_tokens,output_tokens\na,x,1,1\n",
		"empty":          "request_id,arrival_s,input_tokens,output_tokens\n",
	}
	for name, in := range cases {
		if _, err := ReadTrace(strings.NewReader(in)); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

// ---------- SSE ----------

func TestSSEReader(t *testing.T) {
	in := ": comment\n\nevent: token\r\ndata: {\"i\":0}\r\n\r\n" +
		"data: a\ndata: b\n\n" +
		"event: done\ndata: {}\n\n" +
		"event: token\ndata: {\"i\":1}\n" // no blank line: cut mid-event
	r := newSSEReader(strings.NewReader(in))
	want := []sseEvent{{"token", `{"i":0}`}, {"message", "a\nb"}, {"done", "{}"}}
	for _, w := range want {
		ev, err := r.Next()
		if err != nil || ev != w {
			t.Fatalf("got %+v %v, want %+v", ev, err, w)
		}
	}
	if _, err := r.Next(); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("want ErrUnexpectedEOF, got %v", err)
	}
	if _, err := newSSEReader(strings.NewReader("event: done\ndata: {}\n\n")).Next(); err != nil {
		t.Fatal(err)
	}
	r = newSSEReader(strings.NewReader(""))
	if _, err := r.Next(); err != io.EOF {
		t.Fatalf("want EOF, got %v", err)
	}
}

// ---------- open loop ----------

// The replayer must send on schedule even when every earlier request is still
// streaming: that is what makes the load open-loop.
func TestOpenLoopSendsOnScheduleWhileStreamsAreOpen(t *testing.T) {
	gw := fakegw.New(fakegw.Options{Replicas: 1, MaxActive: 100, Step: 20 * time.Millisecond})
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()

	rows := []TraceRow{{"a", 0, 10, 20}, {"b", 1, 10, 20}, {"c", 2, 10, 20}, {"d", 3, 10, 20}}
	// rate 20: sends at 0, 50, 100, 150 ms; each stream lasts 20*20 = 400 ms
	res, _, err := Run(context.Background(), rows, Options{GatewayURL: srv.URL, Rate: 20, DrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range res {
		wantS := float64(i) * 0.05
		if math.Abs(r.ScheduledS-wantS) > 1e-9 {
			t.Errorf("%s scheduled_s = %v, want %v", r.RequestID, r.ScheduledS, wantS)
		}
		if lag := r.SentS - r.ScheduledS; lag < 0 || lag > 0.03 {
			t.Errorf("%s send lag %.1f ms, want 0-30 ms", r.RequestID, lag*1000)
		}
		if r.Outcome != OutcomeOK || r.Tokens != 20 || r.ReplicaID != "r-0001" {
			t.Errorf("%s: %+v", r.RequestID, r)
		}
		if r.TTFTMs < 15 || r.LatencyMs < 380 || r.ITLMeanMs < 15 {
			t.Errorf("%s timings look wrong: ttft=%.1f latency=%.1f itl=%.1f", r.RequestID, r.TTFTMs, r.LatencyMs, r.ITLMeanMs)
		}
	}
}

// scripted serves one canned behaviour per request id.
func scripted(t *testing.T) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != api.PathGenerate || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var req api.GenerateRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("bad body: %v", err)
		}
		if got := r.Header.Get(api.HeaderRequestID); got != req.RequestID {
			t.Errorf("request id header %q, body %q", got, req.RequestID)
		}
		if req.OutputTokens == 0 || req.InputTokens == 0 || req.MaxNewTokens != 0 {
			t.Errorf("tokens not forwarded: %+v", req)
		}
		sse := func(lines ...string) {
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set(api.HeaderReplica, "r-0002")
			w.WriteHeader(200)
			for _, l := range lines {
				io.WriteString(w, l)
				w.(http.Flusher).Flush()
				time.Sleep(2 * time.Millisecond)
			}
		}
		jsonErr := func(status int, code api.ErrorCode) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(api.ErrorBody{Code: code, Message: "x"})
		}
		switch req.RequestID {
		case "ok":
			sse("event: token\ndata: {\"i\":0}\n\n", "event: token\ndata: {\"i\":1}\n\n",
				"event: done\ndata: {\"tokens\":2,\"replica_id\":\"r-0002\"}\n\n")
		case "full":
			jsonErr(429, api.ErrCapacity)
		case "noready":
			jsonErr(503, api.ErrNoReadyReplica)
		case "plain504":
			w.WriteHeader(504)
		case "errevent":
			sse("event: token\ndata: {\"i\":0}\n\n", "event: error\ndata: {\"code\":\"stream_broken\",\"message\":\"m\"}\n\n")
		case "cut":
			sse("event: token\ndata: {\"i\":0}\n\n") // handler returns, body ends without done
		case "garbage":
			sse("event: done\ndata: not json\n\n")
		}
	})
}

func TestOutcomeClassification(t *testing.T) {
	srv := httptest.NewServer(scripted(t))
	defer srv.Close()
	ids := []string{"ok", "full", "noready", "plain504", "errevent", "cut", "garbage"}
	var rows []TraceRow
	for _, id := range ids {
		rows = append(rows, TraceRow{id, 0, 5, 2})
	}
	res, _, err := Run(context.Background(), rows, Options{GatewayURL: srv.URL + "/", Rate: 1, DrainTimeout: 5 * time.Second, RunID: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	type want struct {
		status  int
		outcome Outcome
		code    api.ErrorCode
		tokens  int
	}
	wants := map[string]want{
		"ok":       {200, OutcomeOK, "", 2},
		"full":     {429, OutcomeRejected, api.ErrCapacity, 0},
		"noready":  {503, OutcomeFailed, api.ErrNoReadyReplica, 0},
		"plain504": {504, OutcomeFailed, api.ErrDeadlineExceeded, 0},
		"errevent": {200, OutcomeFailed, api.ErrStreamBroken, 1},
		"cut":      {200, OutcomeFailed, api.ErrStreamBroken, 1},
		"garbage":  {200, OutcomeFailed, CodeBadResponse, 0},
	}
	for _, r := range res {
		w := wants[r.RequestID]
		if r.HTTPStatus != w.status || r.Outcome != w.outcome || r.ErrorCode != w.code || r.Tokens != w.tokens || r.RunID != "t1" {
			t.Errorf("%s: got status=%d outcome=%s code=%s tokens=%d, want %+v",
				r.RequestID, r.HTTPStatus, r.Outcome, r.ErrorCode, r.Tokens, w)
		}
	}
	if res[0].ReplicaID != "r-0002" || res[0].TTFTMs < 0 || res[0].ITLMeanMs < 0 {
		t.Errorf("ok row: %+v", res[0])
	}
	if res[1].TTFTMs != -1 {
		t.Errorf("rejected row must have no TTFT: %+v", res[1])
	}
}

func TestGatewayUnreachable(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listens on url any more
	res, _, err := Run(context.Background(), []TraceRow{{"a", 0, 1, 1}}, Options{GatewayURL: url, Rate: 1, DrainTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].Outcome != OutcomeFailed || res[0].ErrorCode != CodeGatewayUnreachable || res[0].HTTPStatus != 0 {
		t.Fatalf("%+v", res[0])
	}
}

func TestDrainTimeoutCutsOpenStreams(t *testing.T) {
	gw := fakegw.New(fakegw.Options{Replicas: 1, MaxActive: 10, Step: time.Second})
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	start := time.Now()
	res, _, err := Run(context.Background(), []TraceRow{{"slow", 0, 1, 100}}, Options{GatewayURL: srv.URL, Rate: 1, DrainTimeout: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("drain timeout not enforced")
	}
	if res[0].Outcome != OutcomeFailed || res[0].ErrorCode != CodeDrainTimeout || res[0].HTTPStatus != 200 {
		t.Fatalf("%+v", res[0])
	}
}

func TestCancelStopsSendingAndReturnsPartialResults(t *testing.T) {
	gw := fakegw.New(fakegw.Options{Replicas: 1, MaxActive: 10, Step: time.Millisecond})
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	rows := []TraceRow{{"a", 0, 1, 1}, {"b", 10, 1, 1}} // b is due after 10 s
	res, _, err := Run(ctx, rows, Options{GatewayURL: srv.URL, Rate: 1, DrainTimeout: time.Minute})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	if len(res) != 1 || res[0].RequestID != "a" || res[0].Outcome != OutcomeOK {
		t.Fatalf("got %+v", res)
	}
}

func TestFakeGatewayKillProducesGapFailures(t *testing.T) {
	gw := fakegw.New(fakegw.Options{Replicas: 1, MaxActive: 10, Step: 10 * time.Millisecond})
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	rows := []TraceRow{{"open", 0, 1, 50}, {"after", 0.2, 1, 5}}
	var once sync.Once
	go func() {
		time.Sleep(100 * time.Millisecond)
		once.Do(func() { gw.Kill("r-0001") })
	}()
	res, _, err := Run(context.Background(), rows, Options{GatewayURL: srv.URL, Rate: 1, DrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if res[0].ErrorCode != api.ErrStreamBroken || res[0].Tokens == 0 {
		t.Errorf("open stream: %+v", res[0])
	}
	if res[1].HTTPStatus != 502 || res[1].ErrorCode != api.ErrUpstreamUnreachable {
		t.Errorf("request after kill: %+v", res[1])
	}
}

func TestWarmupFlagAndSummary(t *testing.T) {
	gw := fakegw.New(fakegw.Options{Replicas: 1, MaxActive: 1, Step: 50 * time.Millisecond})
	srv := httptest.NewServer(gw.Handler())
	defer srv.Close()
	// all four arrive together; MaxActive=1 admits exactly one
	rows := []TraceRow{{"w", 0, 1, 2}, {"a", 0.001, 1, 2}, {"b", 0.002, 1, 2}, {"c", 0.003, 1, 2}}
	res, _, err := Run(context.Background(), rows, Options{GatewayURL: srv.URL, Rate: 1, Warmup: 1, DrainTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if !res[0].Warmup || res[1].Warmup {
		t.Fatalf("warmup flags wrong: %v %v", res[0].Warmup, res[1].Warmup)
	}
	s := Summarize(res)
	if s.Measured != 3 || s.Rejected != 3 || s.OK != 0 || s.RejectionRate != 1 {
		t.Fatalf("summary %+v", s)
	}
}

// ---------- CSV and summary ----------

func TestWriteFilesCSVAndMeta(t *testing.T) {
	results := []Result{
		{RunID: "r", RequestID: "a", InputTokens: 5, OutputTokens: 2, ScheduledS: 0.5, SentS: 0.5011, SentUnixMs: 1700000000123,
			HTTPStatus: 200, Outcome: OutcomeOK, ReplicaID: "r-0001", TTFTMs: 12.3456, LatencyMs: 50, Tokens: 2, ITLMeanMs: 20},
		{RunID: "r", RequestID: "b", Warmup: true, InputTokens: 5, OutputTokens: 2, Outcome: OutcomeFailed,
			ErrorCode: CodeGatewayUnreachable, TTFTMs: -1, ITLMeanMs: -1, LatencyMs: 1},
	}
	path := filepath.Join(t.TempDir(), "run.csv")
	if err := WriteFiles(path, results, RunMeta{RunID: "r", Labels: map[string]string{"policy": "random"}}); err != nil {
		t.Fatal(err)
	}
	f, _ := os.Open(path)
	defer f.Close()
	recs, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(recs[0], ",") != strings.Join(CSVHeader, ",") {
		t.Fatalf("header %v", recs[0])
	}
	if got := strings.Join(recs[1], ","); got != "r,a,0,5,2,0.500,0.501,1700000000123,200,ok,,r-0001,12.346,50.000,2,20.000" {
		t.Errorf("row 1: %s", got)
	}
	if got := strings.Join(recs[2], ","); got != "r,b,1,5,2,0.000,0.000,0,,failed,gateway_unreachable,,,1.000,0," {
		t.Errorf("row 2: %s", got)
	}
	b, err := os.ReadFile(path + ".meta.json")
	if err != nil || !bytes.Contains(b, []byte(`"policy": "random"`)) {
		t.Fatalf("meta: %s %v", b, err)
	}
}

func TestPercentileMatchesNumpyLinear(t *testing.T) {
	xs := []float64{15, 20, 35, 40, 50}
	cases := map[float64]float64{0: 15, 50: 35, 95: 48, 100: 50, 25: 20}
	for p, want := range cases {
		if got := Percentile(xs, p); math.Abs(got-want) > 1e-9 {
			t.Errorf("p%v = %v, want %v", p, got, want)
		}
	}
	if Percentile(nil, 50) != 0 {
		t.Error("empty input")
	}
}

func TestSummarizeGoodputUsesScheduledSpan(t *testing.T) {
	rs := []Result{
		{ScheduledS: 0, Outcome: OutcomeOK, TTFTMs: 10},
		{ScheduledS: 5, Outcome: OutcomeRejected, ErrorCode: api.ErrCapacity},
		{ScheduledS: 10, Outcome: OutcomeFailed, ErrorCode: api.ErrUpstreamUnreachable},
		{ScheduledS: 10, Outcome: OutcomeOK, TTFTMs: 30},
	}
	s := Summarize(rs)
	if s.GoodputRPS != 0.2 || s.RejectionRate != 0.25 || s.FailedByCode["upstream_unreachable"] != 1 || s.TTFTP50Ms != 20 {
		t.Fatalf("%+v", s)
	}
}
