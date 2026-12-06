// Package replay is TIDE's open-loop trace replayer (WS3, design doc v1.1, §11).
//
// It reads a trace window, sends each request to the gateway at
// arrival_s / rate seconds after the run starts whether or not earlier requests
// have finished, follows each SSE stream to the end, and writes one CSV row per
// request. Every figure in the report is computed from those rows.
package replay

import (
	"encoding/csv"
	"fmt"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"
)

// TraceRow is one request of a trace window.
type TraceRow struct {
	RequestID    string
	ArrivalS     float64 // seconds from the start of the window, at trace speed
	InputTokens  int
	OutputTokens int // simulation oracle, forwarded to the gateway unchanged
}

// Required trace columns. Extra columns are ignored so other teams can replay
// richer CSVs without stripping them.
var traceColumns = []string{"request_id", "arrival_s", "input_tokens", "output_tokens"}

// LoadTrace reads a trace CSV from path. See ReadTrace.
func LoadTrace(path string) ([]TraceRow, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rows, err := ReadTrace(f)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return rows, nil
}

// ReadTrace parses a trace CSV with a header row containing at least
// request_id, arrival_s, input_tokens and output_tokens, in any order.
// Rows are returned sorted by arrival time (stable, so ties keep file order)
// and shifted so the first arrival is at 0.
func ReadTrace(r io.Reader) ([]TraceRow, error) {
	cr := csv.NewReader(r)
	cr.TrimLeadingSpace = true
	header, err := cr.Read()
	if err != nil {
		return nil, fmt.Errorf("read header: %w", err)
	}
	col := map[string]int{}
	for i, h := range header {
		col[strings.ToLower(strings.TrimSpace(h))] = i
	}
	for _, c := range traceColumns {
		if _, ok := col[c]; !ok {
			return nil, fmt.Errorf("missing column %q (have %v)", c, header)
		}
	}

	var rows []TraceRow
	seen := map[string]bool{}
	for line := 2; ; line++ {
		rec, err := cr.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		row, err := parseRow(rec, col)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", line, err)
		}
		if seen[row.RequestID] {
			return nil, fmt.Errorf("line %d: duplicate request_id %q", line, row.RequestID)
		}
		seen[row.RequestID] = true
		rows = append(rows, row)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("trace has no rows")
	}

	sort.SliceStable(rows, func(i, j int) bool { return rows[i].ArrivalS < rows[j].ArrivalS })
	// SPEC-GAP(§11): the doc says arrival_s is relative to the window but not that it
	// starts at 0. We shift so the first request goes out at once instead of idling.
	t0 := rows[0].ArrivalS
	for i := range rows {
		rows[i].ArrivalS -= t0
	}
	return rows, nil
}

func parseRow(rec []string, col map[string]int) (TraceRow, error) {
	get := func(name string) string {
		i := col[name]
		if i >= len(rec) {
			return ""
		}
		return strings.TrimSpace(rec[i])
	}
	row := TraceRow{RequestID: get("request_id")}
	if row.RequestID == "" {
		return row, fmt.Errorf("empty request_id")
	}
	var err error
	if row.ArrivalS, err = strconv.ParseFloat(get("arrival_s"), 64); err != nil || row.ArrivalS < 0 {
		return row, fmt.Errorf("bad arrival_s %q", get("arrival_s"))
	}
	if row.InputTokens, err = strconv.Atoi(get("input_tokens")); err != nil || row.InputTokens < 1 {
		return row, fmt.Errorf("bad input_tokens %q", get("input_tokens"))
	}
	if row.OutputTokens, err = strconv.Atoi(get("output_tokens")); err != nil || row.OutputTokens < 1 {
		return row, fmt.Errorf("bad output_tokens %q", get("output_tokens"))
	}
	return row, nil
}
