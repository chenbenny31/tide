package replay

import (
	"encoding/csv"
	"encoding/json"
	"io"
	"os"
	"strconv"

	"tide/internal/api"
)

// Outcome classifies a request for the analysis scripts.
type Outcome string

const (
	OutcomeOK       Outcome = "ok"       // HTTP 200 and a done event
	OutcomeRejected Outcome = "rejected" // HTTP 429 (replica full); the E1 metric
	OutcomeFailed   Outcome = "failed"   // anything else; error_code says why
)

// Replayer-side error codes for failures the gateway cannot report itself.
// They extend api.ErrorCode values in the error_code column only.
//
// SPEC-GAP(§11): the doc lists gateway codes but not what the replayer writes when
// it never got one. We use these three and keep them distinct from api codes.
const (
	CodeGatewayUnreachable api.ErrorCode = "gateway_unreachable" // dial or transport error before any response
	CodeDrainTimeout       api.ErrorCode = "drain_timeout"       // still open when bench.drain_timeout_s passed
	CodeBadResponse        api.ErrorCode = "bad_response"        // unparseable body or SSE payload
)

// Result is one row of the per-request CSV.
type Result struct {
	RunID        string
	RequestID    string
	Warmup       bool
	InputTokens  int
	OutputTokens int

	ScheduledS float64 // planned send time, seconds after run start (arrival_s / rate)
	SentS      float64 // actual send time, seconds after run start
	SentUnixMs int64   // actual send time, wall clock; aligns with the checker timeline

	HTTPStatus int // 0 if no response
	Outcome    Outcome
	ErrorCode  api.ErrorCode // "" when ok
	ReplicaID  string        // X-Tide-Replica, or the done event's replica_id

	TTFTMs    float64 // -1 if no token arrived
	LatencyMs float64 // send to final byte (done, error, or failure)
	Tokens    int     // token events received
	ITLMeanMs float64 // mean gap between tokens; -1 if fewer than 2 tokens
}

// CSVHeader is the frozen column list of the per-request CSV (§11).
// Empty cells mean "not applicable" (no status, no token, ...).
var CSVHeader = []string{
	"run_id", "request_id", "warmup", "input_tokens", "output_tokens",
	"scheduled_s", "sent_s", "sent_unix_ms",
	"http_status", "outcome", "error_code", "replica_id",
	"ttft_ms", "latency_ms", "tokens", "itl_mean_ms",
}

func (r Result) record() []string {
	f3 := func(v float64) string { return strconv.FormatFloat(v, 'f', 3, 64) }
	opt := func(v float64) string {
		if v < 0 {
			return ""
		}
		return f3(v)
	}
	status := ""
	if r.HTTPStatus != 0 {
		status = strconv.Itoa(r.HTTPStatus)
	}
	warm := "0"
	if r.Warmup {
		warm = "1"
	}
	return []string{
		r.RunID, r.RequestID, warm, strconv.Itoa(r.InputTokens), strconv.Itoa(r.OutputTokens),
		f3(r.ScheduledS), f3(r.SentS), strconv.FormatInt(r.SentUnixMs, 10),
		status, string(r.Outcome), string(r.ErrorCode), r.ReplicaID,
		opt(r.TTFTMs), f3(r.LatencyMs), strconv.Itoa(r.Tokens), opt(r.ITLMeanMs),
	}
}

// WriteCSV writes the header and one row per result, in the order given.
func WriteCSV(w io.Writer, results []Result) error {
	cw := csv.NewWriter(w)
	if err := cw.Write(CSVHeader); err != nil {
		return err
	}
	for _, r := range results {
		if err := cw.Write(r.record()); err != nil {
			return err
		}
	}
	cw.Flush()
	return cw.Error()
}

// RunMeta is written next to the CSV as <out>.meta.json so a figure script can
// group runs without parsing file names.
type RunMeta struct {
	RunID       string            `json:"run_id"`
	Trace       string            `json:"trace"`
	Gateway     string            `json:"gateway"`
	Rate        float64           `json:"rate"`
	Requests    int               `json:"requests"`
	Warmup      int               `json:"warmup"`
	StartUnixMs int64             `json:"start_unix_ms"`
	EndUnixMs   int64             `json:"end_unix_ms"`
	SpanS       float64           `json:"span_s"` // last scheduled send, seconds after start
	Labels      map[string]string `json:"labels"` // experiment, policy, replicas, rate_name, seed, rep, fault ...
	Summary     Summary           `json:"summary"`
}

// WriteFiles writes results to csvPath and meta to csvPath+".meta.json".
func WriteFiles(csvPath string, results []Result, meta RunMeta) error {
	f, err := os.Create(csvPath)
	if err != nil {
		return err
	}
	if err := WriteCSV(f, results); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	b, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(csvPath+".meta.json", append(b, '\n'), 0o644)
}
