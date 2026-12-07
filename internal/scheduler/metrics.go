package scheduler

import (
	"github.com/prometheus/client_golang/prometheus"

	"tide/internal/api"
)

// metrics holds the scheduler series named in §13.
type metrics struct {
	isLeader     prometheus.Gauge
	raftTerm     prometheus.Gauge
	appliedIndex prometheus.Gauge
	replicas     *prometheus.GaugeVec   // label status
	nodes        *prometheus.GaugeVec   // label status
	applyTotal   *prometheus.CounterVec // labels type, result
	dispatch     *prometheus.CounterVec // label result
}

func newMetrics(reg *prometheus.Registry) *metrics {
	m := &metrics{
		isLeader: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tide_sched_is_leader", Help: "1 if this scheduler is the Raft leader.",
		}),
		raftTerm: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tide_sched_raft_term", Help: "Current Raft term.",
		}),
		appliedIndex: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tide_sched_applied_index", Help: "Last Raft index applied to the state machine.",
		}),
		replicas: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tide_sched_replicas", Help: "Replicas by status in the local state.",
		}, []string{"status"}),
		nodes: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tide_sched_nodes", Help: "Nodes by status in the local state.",
		}, []string{"status"}),
		applyTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tide_sched_apply_total", Help: "Store applies by command type and result.",
		}, []string{"type", "result"}),
		dispatch: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tide_sched_dispatch_total", Help: "Binding dispatches to agents by result.",
		}, []string{"result"}),
	}
	reg.MustRegister(m.isLeader, m.raftTerm, m.appliedIndex, m.replicas, m.nodes, m.applyTotal, m.dispatch)
	return m
}

func (m *metrics) update(st api.ClusterState, info api.RaftInfo) {
	leader := 0.0
	if info.Role == "leader" {
		leader = 1
	}
	m.isLeader.Set(leader)
	m.raftTerm.Set(float64(info.Term))
	m.appliedIndex.Set(float64(info.AppliedIndex))

	// status -> count; every known status is written so a drop to 0 shows up
	replicas := map[api.ReplicaStatus]int{api.ReplicaPending: 0, api.ReplicaAssigned: 0, api.ReplicaReady: 0}
	for _, r := range st.Replicas {
		replicas[r.Status]++
	}
	for status, count := range replicas {
		m.replicas.WithLabelValues(string(status)).Set(float64(count))
	}

	nodes := map[api.NodeStatus]int{api.NodeAlive: 0, api.NodeLost: 0}
	for _, n := range st.Nodes {
		nodes[n.Status]++
	}
	for status, count := range nodes {
		m.nodes.WithLabelValues(string(status)).Set(float64(count))
	}
}
