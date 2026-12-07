// Command replay runs one open-loop replay of a trace window against the
// gateway and writes the per-request CSV plus a .meta.json next to it.
//
//	replay -config config/tide.local.yaml -rate 0.125 -out results/e1-random-rep0.csv \
//	       -label experiment=e1 -label policy=random -label replicas=2 -label rep=0
//
// Defaults come from the bench and cluster sections of the config file.
// Exit status: 0 when the run finished (rejections are a result, not an error),
// 1 when it could not run or was interrupted (a partial CSV is still written).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"tide/internal/config"
	"tide/internal/obs"
	"tide/internal/replay"
)

type labels map[string]string

func (l labels) String() string { return fmt.Sprint(map[string]string(l)) }
func (l labels) Set(s string) error {
	k, v, ok := strings.Cut(s, "=")
	if !ok || k == "" {
		return fmt.Errorf("want key=value, got %q", s)
	}
	l[k] = v
	return nil
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "replay:", err)
		os.Exit(1)
	}
}

func run() error {
	lbl := labels{}
	cfgPath := flag.String("config", "config/tide.local.yaml", "TIDE config file")
	trace := flag.String("trace", "", "trace CSV (default bench.trace_window)")
	gateway := flag.String("gateway", "", "gateway base URL (default http://<cluster.gateway.http>)")
	rate := flag.Float64("rate", 0, "rate factor; request i is sent at arrival_s/rate (default bench.rate_e1)")
	warmup := flag.Int("warmup", -1, "requests flagged as warmup (default bench.warmup_requests)")
	drain := flag.Duration("drain", 0, "wait for open streams after the last send (default bench.drain_timeout_s)")
	limit := flag.Int("limit", 0, "replay only the first N requests (0 = all); for smoke tests")
	out := flag.String("out", "", "output CSV path (required); meta goes to <out>.meta.json")
	runID := flag.String("run-id", "", "run id written to every row (default: out file name without .csv)")
	metricsAddr := flag.String("metrics-addr", ":9300", "serve /metrics here during the run (empty disables)")
	logLevel := flag.String("log-level", "info", "debug | info | warn | error")
	flag.Var(lbl, "label", "key=value stored in the meta file; repeatable (experiment, policy, replicas, rate_name, seed, rep, fault)")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	if *out == "" {
		return fmt.Errorf("-out is required")
	}
	if *trace == "" {
		*trace = cfg.Bench.TraceWindow
	}
	if *gateway == "" {
		*gateway = "http://" + cfg.Cluster.Gateway.HTTP
	}
	if *rate == 0 {
		*rate = cfg.Bench.RateE1
	}
	if *rate <= 0 {
		return fmt.Errorf("no rate: pass -rate or set bench.rate_e1 (the pilot sets it)")
	}
	if *warmup < 0 {
		*warmup = cfg.Bench.WarmupRequests
	}
	if *drain == 0 {
		*drain = cfg.Bench.DrainTimeout()
	}
	if *runID == "" {
		*runID = strings.TrimSuffix(filepath.Base(*out), ".csv")
	}

	rows, err := replay.LoadTrace(*trace)
	if err != nil {
		return err
	}
	if *limit > 0 && *limit < len(rows) {
		rows = rows[:*limit]
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		return err
	}

	log := obs.NewLogger(os.Stdout, obs.RoleReplay, *runID, obs.ParseLevel(*logLevel))
	reg := obs.NewRegistry()
	m := replay.NewMetrics(reg)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *metricsAddr != "" {
		go func() {
			if err := obs.Serve(ctx, *metricsAddr, obs.AdminMux(reg)); err != nil {
				log.Warn("metrics_server_failed", "addr", *metricsAddr, "err", err.Error())
			}
		}()
	}

	results, start, runErr := replay.Run(ctx, rows, replay.Options{
		GatewayURL:   *gateway,
		Rate:         *rate,
		Warmup:       *warmup,
		DrainTimeout: *drain,
		RunID:        *runID,
		Log:          log,
		Metrics:      m,
	})
	end := time.Now()

	sum := replay.Summarize(results)
	span := 0.0
	if len(rows) > 0 {
		span = rows[len(rows)-1].ArrivalS / *rate
	}
	meta := replay.RunMeta{
		RunID: *runID, Trace: *trace, Gateway: *gateway, Rate: *rate,
		Requests: len(rows), Warmup: *warmup,
		StartUnixMs: start.UnixMilli(), EndUnixMs: end.UnixMilli(), SpanS: span,
		Labels: lbl, Summary: sum,
	}
	if err := replay.WriteFiles(*out, results, meta); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "%s: %d sent, ok=%d rejected=%d (%.1f%%) failed=%d goodput=%.3f rps ttft p50=%.0f p95=%.0f ms -> %s\n",
		*runID, len(results), sum.OK, sum.Rejected, 100*sum.RejectionRate, sum.Failed, sum.GoodputRPS,
		sum.TTFTP50Ms, sum.TTFTP95Ms, *out)
	if runErr != nil {
		return fmt.Errorf("interrupted after %d of %d requests: %w", len(results), len(rows), runErr)
	}
	return nil
}
