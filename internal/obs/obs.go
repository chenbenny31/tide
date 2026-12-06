// Package obs is TIDE's shared observability plumbing (WS3, design doc v1.1, §13):
// one Prometheus registry and one JSON logger per process, with the same base
// fields everywhere, so CloudWatch queries and Prometheus dashboards work across
// schedulers, agents, the gateway and the bench host.
package obs

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"tide/internal/api"
)

// Process roles, used as the "role" log field and the "role" constant metric label.
const (
	RoleScheduler = "scheduler"
	RoleAgent     = "agent"
	RoleGateway   = "gateway"
	RoleReplay    = "replay"
	RoleChecker   = "checker"
)

// NewRegistry returns a registry with the Go runtime and process collectors
// registered. Every TIDE process uses one registry and serves it on /metrics.
//
// SPEC-GAP(§13): the doc names the 17 TIDE series but not the runtime ones. We add
// the standard go_* and process_* collectors because they cost nothing and explain
// GC pauses and CPU saturation on t3.small; they are not part of the frozen 17.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}

// MetricsHandler serves reg in the Prometheus text format.
func MetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{Registry: reg})
}

// NewLogger returns a JSON slog logger writing to w (os.Stdout when nil).
// Every line carries "role" and "id" so logs from all seven processes can be
// merged in CloudWatch Logs Insights and filtered by process.
//
// Timestamps are RFC 3339 with nanoseconds in UTC under "time", the slog default
// key, so the replayer CSV, checker timeline and logs line up on the bench host.
func NewLogger(w io.Writer, role, id string, level slog.Level) *slog.Logger {
	if w == nil {
		w = os.Stdout
	}
	h := slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey && a.Value.Kind() == slog.KindTime {
				a.Value = slog.StringValue(a.Value.Time().UTC().Format(time.RFC3339Nano))
			}
			return a
		},
	})
	return slog.New(h).With("role", role, "id", id)
}

// ParseLevel maps "debug", "info", "warn" and "error" to slog levels; anything else is info.
func ParseLevel(s string) slog.Level {
	var l slog.Level
	if err := l.UnmarshalText([]byte(s)); err != nil {
		return slog.LevelInfo
	}
	return l
}

// AdminMux returns a mux with /healthz and /metrics. Processes that already serve
// their own API on a mux (scheduler, agent, gateway) mount these themselves; the
// replayer and checker, which serve nothing else, use this directly.
func AdminMux(reg *prometheus.Registry) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+api.PathHealth, func(w http.ResponseWriter, _ *http.Request) {
		w.Write([]byte("ok"))
	})
	mux.Handle("GET "+api.PathMetrics, MetricsHandler(reg))
	return mux
}

// Serve runs an HTTP server for h on addr until ctx ends, then shuts it down
// with a short grace period. It returns nil on a clean shutdown.
func Serve(ctx context.Context, addr string, h http.Handler) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return ServeListener(ctx, ln, h)
}

// ServeListener is Serve on an existing listener (tests use port 0).
func ServeListener(ctx context.Context, ln net.Listener, h http.Handler) error {
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(ln) }()
	select {
	case err := <-errc:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
		return nil
	}
}
