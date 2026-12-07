package agent

import (
	"github.com/prometheus/client_golang/prometheus"

	"tide/internal/api"
)

// metrics holds the agent series named in §13.
type metrics struct {
	replicas         *prometheus.GaugeVec   // label state
	activeSequences  *prometheus.GaugeVec   // label replica_id
	kvReserved       *prometheus.GaugeVec   // label replica_id
	admissionRejects *prometheus.CounterVec // labels replica_id, reason
	staleRejects     prometheus.Counter
}

func newMetrics(reg *prometheus.Registry) *metrics {
	m := &metrics{
		replicas: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tide_agent_replicas", Help: "Replicas on this agent by state.",
		}, []string{"state"}),
		activeSequences: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tide_agent_active_sequences", Help: "Live sequences per replica.",
		}, []string{"replica_id"}),
		kvReserved: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tide_agent_kv_reserved_tokens", Help: "Reserved KV tokens per replica.",
		}, []string{"replica_id"}),
		admissionRejects: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tide_agent_admission_rejects_total", Help: "Requests rejected with 429 by reason.",
		}, []string{"replica_id", "reason"}),
		staleRejects: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "tide_agent_stale_rejects_total", Help: "Commands and requests rejected for a stale generation.",
		}),
	}
	reg.MustRegister(m.replicas, m.activeSequences, m.kvReserved, m.admissionRejects, m.staleRejects)
	return m
}

func (m *metrics) update(byState map[string]int, stats map[string]api.EngineStats) {
	for state, count := range byState {
		m.replicas.WithLabelValues(state).Set(float64(count))
	}
	// replicas come and go, so drop old label values before writing the current ones
	m.activeSequences.Reset()
	m.kvReserved.Reset()
	for id, st := range stats {
		m.activeSequences.WithLabelValues(id).Set(float64(st.Active))
		m.kvReserved.WithLabelValues(id).Set(float64(st.KVReservedTokens))
	}
}
