package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"tide/internal/api"
	"tide/internal/sse"
)

// maxBody bounds a GenerateRequest body; real ones are under 200 bytes.
const maxBody = 64 << 10

// requestResult is what the gateway logs and counts for one request.
type requestResult struct {
	requestID string
	replicaID string
	outcome   string
	code      api.ErrorCode
	ttft      time.Duration // 0 when no token was relayed
	detail    string
}

// handleGenerate implements POST /v1/generate (§10 steps 1-7).
func (g *Gateway) handleGenerate(w http.ResponseWriter, r *http.Request) {
	// Wall-clock time for the deadline and TTFT; g.now only drives catalog staleness.
	received := time.Now()
	res := requestResult{}
	defer func() { g.finish(res) }()

	// 1. Decode and validate.
	body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
	var req api.GenerateRequest
	switch {
	case err != nil:
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "read body: "+err.Error())
		return
	case len(body) > maxBody:
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "body too large")
		return
	case json.Unmarshal(body, &req) != nil:
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "body is not a GenerateRequest")
		return
	}
	res.requestID = req.RequestID
	switch {
	case req.RequestID == "":
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "request_id is empty")
		return
	case req.InputTokens < 1:
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "input_tokens < 1")
		return
	case req.OutputTokens < 1:
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "output_tokens < 1")
		return
	}

	// 2-4. Pick one replica from a usable catalog and count it in flight.
	rep, code := g.pick()
	if code != "" {
		res = g.reject(w, res, http.StatusServiceUnavailable, code, "no route")
		return
	}
	defer g.release(rep.ReplicaID)
	res.replicaID = rep.ReplicaID

	// 5. One upstream attempt, ending at the deadline or when the client leaves.
	ctx, cancel := context.WithDeadline(r.Context(), received.Add(g.cfg.Gateway.RequestDeadline()))
	defer cancel()
	target := baseURL(rep.Addr) + "/v1/replicas/" + url.PathEscape(rep.ReplicaID) + "/generate"
	ureq, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		res = g.reject(w, res, http.StatusBadGateway, api.ErrUpstreamUnreachable, err.Error())
		return
	}
	ureq.Header.Set("Content-Type", "application/json")
	ureq.Header.Set(api.HeaderGeneration, strconv.FormatUint(rep.Generation, 10))
	ureq.Header.Set(api.HeaderRequestID, req.RequestID)

	resp, err := g.upstream.Do(ureq)
	if err != nil {
		if r.Context().Err() != nil {
			res.outcome, res.detail = outcomeStreamError, "client gone before upstream answered"
			return
		}
		// SPEC-GAP(§10): the table has no row for the 60 s deadline passing before
		// the agent answers; it falls under "any other" and maps to 502.
		res = g.reject(w, res, http.StatusBadGateway, api.ErrUpstreamUnreachable, err.Error())
		return
	}
	defer resp.Body.Close()

	// 6. Map the upstream answer; never retry on another replica.
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusTooManyRequests:
		res = g.reject(w, res, http.StatusTooManyRequests, api.ErrCapacity, "replica "+rep.ReplicaID+" is full")
		return
	case http.StatusConflict:
		res = g.reject(w, res, http.StatusServiceUnavailable, api.ErrStaleGeneration, "stale route to "+rep.ReplicaID)
		return
	case http.StatusNotFound:
		res = g.reject(w, res, http.StatusServiceUnavailable, api.ErrUnknownReplica, rep.ReplicaID+" not on "+rep.NodeID)
		return
	case http.StatusBadRequest:
		res = g.reject(w, res, http.StatusBadRequest, api.ErrBadRequest, "rejected by replica")
		return
	default:
		res = g.reject(w, res, http.StatusBadGateway, api.ErrUpstreamUnreachable,
			"upstream status "+strconv.Itoa(resp.StatusCode))
		return
	}

	// 7. Relay the stream.
	res = g.relay(w, r, ctx, resp.Body, received, res)
}

// relay copies the agent's SSE events to the client until done or error. It
// ends the stream itself with stream_broken or deadline_exceeded when the
// upstream stops early.
func (g *Gateway) relay(w http.ResponseWriter, r *http.Request, ctx context.Context,
	upstream io.Reader, received time.Time, res requestResult) requestResult {

	w.Header().Set(api.HeaderReplica, res.replicaID)
	sw, err := sse.NewWriter(w)
	if err != nil {
		return g.reject(w, res, http.StatusInternalServerError, api.ErrStreamBroken, err.Error())
	}
	clientGone := func(err error) requestResult {
		res.outcome, res.detail = outcomeStreamError, "client gone: "+err.Error()
		return res
	}
	endWith := func(code api.ErrorCode, outcome, detail string) requestResult {
		res.outcome, res.code, res.detail = outcome, code, detail
		if err := sw.Send(api.EventError, api.ErrorEvent{Code: code, Message: detail}); err != nil {
			return clientGone(err)
		}
		return res
	}

	rd := sse.NewReader(upstream)
	for {
		ev, data, err := rd.Next()
		if err != nil {
			switch {
			case r.Context().Err() != nil:
				return clientGone(r.Context().Err())
			case errors.Is(ctx.Err(), context.DeadlineExceeded):
				return endWith(api.ErrDeadlineExceeded, outcomeDeadline, "request deadline passed mid-stream")
			case err == io.EOF:
				return endWith(api.ErrStreamBroken, outcomeStreamError, "upstream ended without done")
			default:
				return endWith(api.ErrStreamBroken, outcomeStreamError, "upstream: "+err.Error())
			}
		}
		switch ev {
		case api.EventToken, api.EventDone, api.EventError:
		default:
			continue // SPEC-GAP(§10): unknown events are not defined; drop them.
		}
		if err := sw.Send(ev, json.RawMessage(data)); err != nil {
			if r.Context().Err() != nil {
				return clientGone(err)
			}
			return endWith(api.ErrStreamBroken, outcomeStreamError, "bad upstream event: "+err.Error())
		}
		switch ev {
		case api.EventToken:
			if res.ttft == 0 {
				res.ttft = time.Since(received)
				g.m.ttft.WithLabelValues(g.policy).Observe(res.ttft.Seconds())
			}
		case api.EventDone:
			res.outcome = outcomeSuccess
			return res
		case api.EventError:
			var ee api.ErrorEvent
			_ = json.Unmarshal(data, &ee)
			res.code, res.detail = ee.Code, "upstream error: "+ee.Message
			res.outcome = outcomeStreamError
			if ee.Code == api.ErrDeadlineExceeded {
				res.outcome = outcomeDeadline
			}
			return res
		}
	}
}

// reject writes an ErrorBody response and fills the result's outcome.
func (g *Gateway) reject(w http.ResponseWriter, res requestResult, status int, code api.ErrorCode, msg string) requestResult {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(api.ErrorBody{Code: code, Message: msg})
	res.code, res.detail = code, msg
	res.outcome = outcomeForStatus(status)
	return res
}

func outcomeForStatus(status int) string {
	switch status {
	case http.StatusTooManyRequests:
		return outcomeRejected429
	case http.StatusServiceUnavailable:
		return outcomeUnavail503
	case http.StatusBadRequest:
		return outcomeBadReq400
	case http.StatusBadGateway:
		return outcomeUpstream502
	default:
		return outcomeStreamError
	}
}

// finish counts the request and logs request_finished (§13).
func (g *Gateway) finish(res requestResult) {
	if res.outcome == "" {
		res.outcome = outcomeStreamError // unreachable: every path sets an outcome
	}
	g.m.requests.WithLabelValues(g.policy, res.outcome).Inc()
	attrs := []any{
		"request_id", res.requestID,
		"replica_id", res.replicaID,
		"policy", g.policy,
		"outcome", res.outcome,
	}
	if res.ttft > 0 {
		attrs = append(attrs, "ttft_ms", float64(res.ttft.Microseconds())/1000)
	} else {
		attrs = append(attrs, "ttft_ms", nil)
	}
	if res.code != "" {
		attrs = append(attrs, "code", string(res.code), "detail", res.detail)
	}
	g.log.Info("request_finished", attrs...)
}
