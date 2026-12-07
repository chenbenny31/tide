package gateway

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Outcomes match the result CSV outcomes in §11, minus drain_timeout and
// client_error, which only the client can see (§13).
const (
	outcomeSuccess     = "success"
	outcomeRejected429 = "rejected_429"
	outcomeUnavail503  = "unavailable_503"
	outcomeUpstream502 = "upstream_502"
	outcomeBadReq400   = "bad_request_400"
	outcomeStreamError = "stream_error"
	outcomeDeadline    = "deadline"
)

type metrics struct {
	requests        *prometheus.CounterVec
	inflight        *prometheus.GaugeVec
	catalogReplicas prometheus.Gauge
	ttft            *prometheus.HistogramVec
}

// newMetrics registers the five gateway series of §13 on a fresh registry with
// the Go and process collectors, as obs.NewRegistry does.
//
// SPEC-GAP(§13): internal/obs is not on main yet (it lives on ws3/bench-deploy),
// so the gateway builds the same registry itself. Switch to obs.NewRegistry once
// WS3 merges.
func newMetrics(g *Gateway) (*prometheus.Registry, *metrics) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	m := &metrics{
		requests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "tide_gateway_requests_total",
			Help: "Requests answered by the gateway, by routing policy and outcome.",
		}, []string{"policy", "outcome"}),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "tide_gateway_inflight",
			Help: "Requests in flight on each replica, as counted by this gateway.",
		}, []string{"replica_id"}),
		catalogReplicas: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "tide_gateway_catalog_replicas",
			Help: "Ready replicas in the cached catalog.",
		}),
		ttft: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "tide_gateway_ttft_seconds",
			Help:    "Time from receiving a request to relaying its first token.",
			Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
		}, []string{"policy"}),
	}
	catalogAge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "tide_gateway_catalog_age_seconds",
		Help: "Seconds since the catalog was last refreshed successfully (0 when static).",
	}, g.catalogAge)
	reg.MustRegister(m.requests, m.inflight, m.catalogReplicas, m.ttft, catalogAge)
	return reg, m
}

func metricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})
}
