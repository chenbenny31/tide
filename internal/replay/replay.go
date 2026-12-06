package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"tide/internal/api"
)

// Options configures one replay run.
type Options struct {
	GatewayURL   string        // base URL, e.g. "http://gateway:8080"
	Rate         float64       // rate factor: request i is sent at arrival_s / Rate
	Warmup       int           // the first Warmup requests are flagged warmup=1 in the CSV
	DrainTimeout time.Duration // after the last send, wait this long for open streams
	RunID        string

	Client  *http.Client // nil means NewClient()
	Log     *slog.Logger // nil means discard
	Metrics *Metrics     // nil means no metrics
}

// NewClient returns an HTTP client suited to open-loop replay: no overall
// timeout (streams last tens of seconds), a large idle pool so bursts do not
// pay for new connections, and no compression so tokens arrive as sent.
func NewClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: 2 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		MaxIdleConns:        2048,
		MaxIdleConnsPerHost: 2048,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}}
}

// Run replays rows in open loop and returns one Result per request that was
// sent, in trace order, plus the wall-clock start of the run.
//
// If ctx ends early, Run stops sending, gives open streams no drain time,
// returns the results so far and ctx.Err().
func Run(ctx context.Context, rows []TraceRow, opt Options) ([]Result, time.Time, error) {
	if opt.Rate <= 0 {
		return nil, time.Time{}, fmt.Errorf("rate must be > 0, got %v", opt.Rate)
	}
	if opt.Client == nil {
		opt.Client = NewClient()
	}
	if opt.Log == nil {
		opt.Log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	url := strings.TrimRight(opt.GatewayURL, "/") + api.PathGenerate

	// streams is cancelled either by the caller or when the drain timeout passes.
	streams, cancelStreams := context.WithCancel(ctx)
	defer cancelStreams()

	results := make([]Result, len(rows))
	sent := make([]bool, len(rows))
	var wg sync.WaitGroup

	start := time.Now()
	opt.Log.Info("replay_started", "run_id", opt.RunID, "requests", len(rows), "rate", opt.Rate,
		"gateway", opt.GatewayURL, "start_unix_ms", start.UnixMilli())

	timer := time.NewTimer(0)
	defer timer.Stop()
	<-timer.C
	aborted := false
send:
	for i, row := range rows {
		scheduled := time.Duration(row.ArrivalS / opt.Rate * float64(time.Second))
		if wait := time.Until(start.Add(scheduled)); wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-ctx.Done():
				aborted = true
				break send
			}
		} else if ctx.Err() != nil {
			aborted = true
			break send
		}
		sent[i] = true
		wg.Add(1)
		go func(i int, row TraceRow) {
			defer wg.Done()
			r := doRequest(streams, opt, url, row, start, scheduled)
			r.Warmup = i < opt.Warmup
			opt.Metrics.observe(r)
			results[i] = r
		}(i, row)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	if aborted {
		cancelStreams()
		<-done
	} else {
		drain := time.NewTimer(opt.DrainTimeout)
		select {
		case <-done:
			drain.Stop()
		case <-drain.C:
			opt.Log.Warn("drain_timeout", "run_id", opt.RunID, "timeout_s", opt.DrainTimeout.Seconds())
			cancelStreams()
			<-done
		case <-ctx.Done():
			cancelStreams()
			<-done
		}
	}

	out := make([]Result, 0, len(rows))
	for i := range rows {
		if sent[i] {
			out = append(out, results[i])
		}
	}
	s := Summarize(out)
	opt.Log.Info("replay_finished", "run_id", opt.RunID, "sent", len(out), "ok", s.OK,
		"rejected", s.Rejected, "failed", s.Failed, "rejection_rate", s.RejectionRate,
		"max_send_lag_ms", s.MaxSendLagMs, "elapsed_s", time.Since(start).Seconds())
	if ctx.Err() != nil {
		return out, start, ctx.Err()
	}
	return out, start, nil
}

// doRequest sends one request and follows its stream to the end.
func doRequest(ctx context.Context, opt Options, url string, row TraceRow, start time.Time, scheduled time.Duration) Result {
	res := Result{
		RunID:        opt.RunID,
		RequestID:    row.RequestID,
		InputTokens:  row.InputTokens,
		OutputTokens: row.OutputTokens,
		ScheduledS:   scheduled.Seconds(),
		TTFTMs:       -1,
		ITLMeanMs:    -1,
	}
	body, _ := json.Marshal(api.GenerateRequest{
		RequestID:    row.RequestID,
		InputTokens:  row.InputTokens,
		OutputTokens: row.OutputTokens,
	})

	sentAt := time.Now()
	res.SentS = sentAt.Sub(start).Seconds()
	res.SentUnixMs = sentAt.UnixMilli()
	finish := func(outcome Outcome, code api.ErrorCode) Result {
		res.Outcome, res.ErrorCode = outcome, code
		res.LatencyMs = ms(time.Since(sentAt))
		if outcome != OutcomeOK && outcome != OutcomeRejected {
			opt.Log.Debug("request_failed", "run_id", opt.RunID, "request_id", row.RequestID,
				"http_status", res.HTTPStatus, "code", code, "tokens", res.Tokens)
		}
		return res
	}
	// cancelled tells a drain or abort apart from a real network failure.
	cancelled := func() bool { return ctx.Err() != nil }

	opt.Metrics.inflight(1)
	defer opt.Metrics.inflight(-1)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return finish(OutcomeFailed, CodeBadResponse)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set(api.HeaderRequestID, row.RequestID)

	resp, err := opt.Client.Do(req)
	if err != nil {
		if cancelled() {
			return finish(OutcomeFailed, CodeDrainTimeout)
		}
		return finish(OutcomeFailed, CodeGatewayUnreachable)
	}
	defer resp.Body.Close()
	res.HTTPStatus = resp.StatusCode
	res.ReplicaID = resp.Header.Get(api.HeaderReplica)

	if resp.StatusCode != http.StatusOK {
		var eb api.ErrorBody
		_ = json.NewDecoder(io.LimitReader(resp.Body, 64<<10)).Decode(&eb)
		code := eb.Code
		if code == "" {
			code = codeForStatus(resp.StatusCode)
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			return finish(OutcomeRejected, code)
		}
		return finish(OutcomeFailed, code)
	}

	var firstTok, lastTok time.Time
	sr := newSSEReader(resp.Body)
	for {
		ev, err := sr.Next()
		if err != nil {
			if cancelled() {
				return finish(OutcomeFailed, CodeDrainTimeout)
			}
			// EOF before done or error: the gateway or replica went away mid-stream.
			return finish(OutcomeFailed, api.ErrStreamBroken)
		}
		switch ev.Name {
		case api.EventToken:
			now := time.Now()
			if res.Tokens == 0 {
				firstTok = now
				res.TTFTMs = ms(now.Sub(sentAt))
			}
			lastTok = now
			res.Tokens++
			if res.Tokens > 1 {
				res.ITLMeanMs = ms(lastTok.Sub(firstTok)) / float64(res.Tokens-1)
			}
		case api.EventDone:
			var d api.DoneEvent
			if err := json.Unmarshal([]byte(ev.Data), &d); err != nil {
				return finish(OutcomeFailed, CodeBadResponse)
			}
			if res.ReplicaID == "" {
				res.ReplicaID = d.ReplicaID
			}
			return finish(OutcomeOK, "")
		case api.EventError:
			var e api.ErrorEvent
			_ = json.Unmarshal([]byte(ev.Data), &e)
			code := e.Code
			if code == "" {
				code = api.ErrStreamBroken
			}
			return finish(OutcomeFailed, code)
		}
		// unknown events (keep-alives, future additions) are ignored
	}
}

// codeForStatus fills in error_code when a non-200 response has no JSON body.
// SPEC-GAP(§9): the gateway always sends ErrorBody, but a proxy or a crashed
// gateway might not, so map the statuses the doc assigns to gateway codes.
func codeForStatus(status int) api.ErrorCode {
	switch status {
	case http.StatusBadRequest:
		return api.ErrBadRequest
	case http.StatusTooManyRequests:
		return api.ErrCapacity
	case http.StatusBadGateway:
		return api.ErrUpstreamUnreachable
	case http.StatusServiceUnavailable:
		return api.ErrNoReadyReplica
	case http.StatusGatewayTimeout:
		return api.ErrDeadlineExceeded
	}
	return CodeBadResponse
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
