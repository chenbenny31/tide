package replay

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the replayer series. A nil *Metrics is valid and records nothing.
//
// SPEC-GAP(§13): the 17 frozen series are owned per process; the doc gives the
// replayer none by name. These four are prefixed tide_bench_ and only explain a
// run live in Grafana/Prometheus. Figures always come from the CSV.
type Metrics struct {
	requests *prometheus.CounterVec // labels outcome, code
	open     prometheus.Gauge
	ttft     prometheus.Histogram
	sendLag  prometheus.Histogram
}

func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tide_bench_requests_total", Help: "Replayed requests by outcome and error code.",
		}, []string{"outcome", "code"}),
		open: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tide_bench_inflight_requests", Help: "Requests sent and not yet finished.",
		}),
		ttft: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "tide_bench_ttft_seconds",
			Help:    "Time to first token seen by the replayer, successful requests only.",
			Buckets: []float64{.01, .025, .05, .075, .1, .15, .2, .3, .5, .75, 1, 2, 5},
		}),
		sendLag: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "tide_bench_send_lag_seconds",
			Help:    "Actual minus planned send time; large values mean the open loop slipped.",
			Buckets: []float64{.0005, .001, .002, .005, .01, .025, .05, .1, .25},
		}),
	}
	reg.MustRegister(m.requests, m.open, m.ttft, m.sendLag)
	return m
}

func (m *Metrics) observe(r Result) {
	if m == nil {
		return
	}
	m.requests.WithLabelValues(string(r.Outcome), string(r.ErrorCode)).Inc()
	if r.Outcome == OutcomeOK && r.TTFTMs >= 0 {
		m.ttft.Observe(r.TTFTMs / 1000)
	}
	if lag := r.SentS - r.ScheduledS; lag >= 0 {
		m.sendLag.Observe(lag)
	}
}

func (m *Metrics) inflight(delta float64) {
	if m == nil {
		return
	}
	m.open.Add(delta)
}
