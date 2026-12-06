// Command fakegw serves WS3's fake gateway (internal/replay/fakegw) so the
// replayer, Prometheus and analysis scripts can be smoke-tested before the real
// gateway (WS4) is merged. Not for experiments.
package main

import (
	"context"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"tide/internal/api"
	"tide/internal/obs"
	"tide/internal/replay/fakegw"
)

func main() {
	addr := flag.String("addr", ":8080", "listen address")
	replicas := flag.Int("replicas", 2, "fake replicas")
	maxActive := flag.Int("max-active", 4, "admitted requests per replica before 429")
	step := flag.Duration("step", 22*time.Millisecond, "time per token")
	policy := flag.String("policy", api.PolicyLeastInflight, "random | least_inflight")
	seed := flag.Int64("seed", 42, "routing seed for random")
	flag.Parse()

	gw := fakegw.New(fakegw.Options{Replicas: *replicas, MaxActive: *maxActive, Step: *step, Policy: *policy, Seed: *seed})
	log := obs.NewLogger(os.Stdout, obs.RoleGateway, "fakegw", obs.ParseLevel("info"))
	log.Info("fakegw_started", "addr", *addr, "replicas", *replicas, "policy", *policy)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	mux := http.NewServeMux()
	mux.Handle("/", gw.Handler())
	mux.Handle("GET "+api.PathMetrics, obs.MetricsHandler(obs.NewRegistry()))
	if err := obs.Serve(ctx, *addr, mux); err != nil {
		fmt.Fprintln(os.Stderr, "fakegw:", err)
		os.Exit(1)
	}
}
