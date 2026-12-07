package replay

import (
	"math"
	"sort"
)

// Summary is the quick per-run digest printed at the end of a replay and stored
// in the meta file. The analysis scripts recompute everything from the CSV; this
// exists so an operator can sanity-check a run without opening Python.
type Summary struct {
	Measured      int            `json:"measured"` // non-warmup requests
	OK            int            `json:"ok"`
	Rejected      int            `json:"rejected"`
	Failed        int            `json:"failed"`
	RejectionRate float64        `json:"rejection_rate"` // rejected / measured
	GoodputRPS    float64        `json:"goodput_rps"`    // ok / span of measured sends
	TTFTP50Ms     float64        `json:"ttft_p50_ms"`
	TTFTP95Ms     float64        `json:"ttft_p95_ms"`
	FailedByCode  map[string]int `json:"failed_by_code"`
	MaxSendLagMs  float64        `json:"max_send_lag_ms"` // worst sent_s - scheduled_s
}

// Summarize computes Summary over the non-warmup results.
//
// Goodput uses the scheduled span of the measured requests (first to last planned
// send), so it is the rate of successful requests while load was being offered and
// does not depend on how long the tail took to drain.
func Summarize(results []Result) Summary {
	s := Summary{FailedByCode: map[string]int{}}
	var ttfts []float64
	first, last := math.Inf(1), math.Inf(-1)
	for _, r := range results {
		if lag := (r.SentS - r.ScheduledS) * 1000; lag > s.MaxSendLagMs {
			s.MaxSendLagMs = lag
		}
		if r.Warmup {
			continue
		}
		s.Measured++
		first = math.Min(first, r.ScheduledS)
		last = math.Max(last, r.ScheduledS)
		switch r.Outcome {
		case OutcomeOK:
			s.OK++
			if r.TTFTMs >= 0 {
				ttfts = append(ttfts, r.TTFTMs)
			}
		case OutcomeRejected:
			s.Rejected++
		default:
			s.Failed++
			s.FailedByCode[string(r.ErrorCode)]++
		}
	}
	if s.Measured > 0 {
		s.RejectionRate = float64(s.Rejected) / float64(s.Measured)
	}
	if span := last - first; s.Measured > 1 && span > 0 {
		s.GoodputRPS = float64(s.OK) / span
	}
	s.TTFTP50Ms = Percentile(ttfts, 50)
	s.TTFTP95Ms = Percentile(ttfts, 95)
	return s
}

// Percentile returns the p-th percentile of xs by linear interpolation between
// closest ranks (the same definition as numpy's default), or 0 for empty input.
func Percentile(xs []float64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	s := append([]float64(nil), xs...)
	sort.Float64s(s)
	pos := p / 100 * float64(len(s)-1)
	lo := int(math.Floor(pos))
	hi := int(math.Ceil(pos))
	return s[lo] + (s[hi]-s[lo])*(pos-float64(lo))
}
