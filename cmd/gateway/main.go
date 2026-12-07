// Command gateway runs TIDE's request router (design doc §10).
//
//	gateway --config config/tide.local.yaml [--policy random|least_inflight]
//	        [--static-catalog catalog.json] [--listen :8080] [--log-level info]
//
// --static-catalog loads a fixed api.CatalogResponse and disables the catalog
// refresher; it is for running against agents before the schedulers work.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/gateway"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "config/tide.local.yaml", "config file")
	policy := flag.String("policy", "", "routing policy, overrides gateway.policy (random | least_inflight)")
	static := flag.String("static-catalog", "", "JSON CatalogResponse to route with instead of the live catalog")
	listen := flag.String("listen", "", "listen address (default: the port of cluster.gateway.http on all interfaces)")
	level := flag.String("log-level", "info", "debug | info | warn | error")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	if *policy != "" {
		if *policy != api.PolicyRandom && *policy != api.PolicyLeastInflight {
			return fmt.Errorf("--policy %q: want %s or %s", *policy, api.PolicyRandom, api.PolicyLeastInflight)
		}
		cfg.Gateway.Policy = *policy
	}
	addr := *listen
	if addr == "" {
		_, port, err := net.SplitHostPort(cfg.Cluster.Gateway.HTTP)
		if err != nil {
			return fmt.Errorf("cluster.gateway.http %q: %w", cfg.Cluster.Gateway.HTTP, err)
		}
		addr = ":" + port
	}

	log := newLogger(*level)
	g := gateway.New(cfg, log)
	if *static != "" {
		cat, err := loadCatalog(*static)
		if err != nil {
			return err
		}
		g.UseStaticCatalog(cat)
		log.Info("static_catalog_loaded", "file", *static, "replicas", len(cat.Replicas))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: g.Handler(), ReadHeaderTimeout: 5 * time.Second}
	errc := make(chan error, 2)
	go func() { errc <- srv.Serve(ln) }()
	go func() { errc <- g.Run(ctx) }()
	log.Info("gateway_started", "listen", ln.Addr().String(), "policy", g.Policy(),
		"static", *static != "", "seed", cfg.Gateway.Seed)

	select {
	case <-ctx.Done():
	case err := <-errc:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	}
	shutdown, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdown)
	log.Info("gateway_stopped")
	return nil
}

// newLogger writes JSON lines to stdout with the same base fields as
// obs.NewLogger on ws3/bench-deploy ("role", "id", RFC 3339 UTC time).
//
// SPEC-GAP(§13): internal/obs is not on main yet; switch to obs.NewLogger once
// WS3 merges.
func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(level)); err != nil {
		l = slog.LevelInfo
	}
	h := slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: l,
		ReplaceAttr: func(groups []string, a slog.Attr) slog.Attr {
			if len(groups) == 0 && a.Key == slog.TimeKey && a.Value.Kind() == slog.KindTime {
				a.Value = slog.StringValue(a.Value.Time().UTC().Format(time.RFC3339Nano))
			}
			return a
		},
	})
	return slog.New(h).With("role", "gateway", "id", "gateway")
}

func loadCatalog(path string) (api.CatalogResponse, error) {
	var cat api.CatalogResponse
	raw, err := os.ReadFile(path)
	if err != nil {
		return cat, err
	}
	if err := json.Unmarshal(raw, &cat); err != nil {
		return cat, fmt.Errorf("%s: %w", path, err)
	}
	for _, r := range cat.Replicas {
		if r.ReplicaID == "" || r.Addr == "" {
			return cat, fmt.Errorf("%s: catalog entry needs replica_id and addr: %+v", path, r)
		}
	}
	return cat, nil
}
