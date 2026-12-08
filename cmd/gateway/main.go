// Command gateway runs TIDE's request router (design doc §10).
//
//	gateway -config config/tide.local.yaml [-policy random|least_inflight]
//	        [-seed n] [-static-catalog catalog.json] [-listen :8080] [-log-level info]
//
// -seed overrides gateway.seed; run scripts pass 42 + rep (§12) so that each
// repetition of a random-routing run makes different choices.
// -static-catalog loads a fixed api.CatalogResponse and disables the catalog
// refresher; it is for running against agents before the schedulers work.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"

	"tide/internal/api"
	"tide/internal/config"
	"tide/internal/gateway"
	"tide/internal/obs"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "gateway:", err)
		os.Exit(1)
	}
}

// options are the parsed command-line flags.
type options struct {
	config        string
	policy        string
	seed          int64
	seedSet       bool // -seed given; 0 is a valid seed, so presence is tracked separately
	staticCatalog string
	listen        string
	logLevel      string
}

func parseArgs(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("gateway", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.config, "config", "config/tide.local.yaml", "config file")
	fs.StringVar(&o.policy, "policy", "", "routing policy, overrides gateway.policy (random | least_inflight)")
	fs.Int64Var(&o.seed, "seed", 0, "routing RNG seed, overrides gateway.seed")
	fs.StringVar(&o.staticCatalog, "static-catalog", "", "JSON CatalogResponse to route with instead of the live catalog")
	fs.StringVar(&o.listen, "listen", "", "listen address (default: the port of cluster.gateway.http on all interfaces)")
	fs.StringVar(&o.logLevel, "log-level", "info", "debug | info | warn | error")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "seed" {
			o.seedSet = true
		}
	})
	if o.policy != "" && o.policy != api.PolicyRandom && o.policy != api.PolicyLeastInflight {
		return o, fmt.Errorf("-policy %q: want %s or %s", o.policy, api.PolicyRandom, api.PolicyLeastInflight)
	}
	return o, nil
}

// apply writes the flag overrides into the gateway section of cfg.
func (o options) apply(cfg *config.Config) {
	if o.policy != "" {
		cfg.Gateway.Policy = o.policy
	}
	if o.seedSet {
		cfg.Gateway.Seed = o.seed
	}
}

// listenAddr is -listen, or the port of cluster.gateway.http on all interfaces.
func (o options) listenAddr(cfg config.Config) (string, error) {
	if o.listen != "" {
		return o.listen, nil
	}
	_, port, err := net.SplitHostPort(cfg.Cluster.Gateway.HTTP)
	if err != nil {
		return "", fmt.Errorf("cluster.gateway.http %q: %w", cfg.Cluster.Gateway.HTTP, err)
	}
	return ":" + port, nil
}

func run(args []string) error {
	o, err := parseArgs(args, os.Stderr)
	if err != nil {
		return err
	}
	cfg, err := config.Load(o.config)
	if err != nil {
		return err
	}
	o.apply(&cfg)
	addr, err := o.listenAddr(cfg)
	if err != nil {
		return err
	}

	log := obs.NewLogger(os.Stdout, obs.RoleGateway, "gateway", obs.ParseLevel(o.logLevel))
	g := gateway.New(cfg, log)
	if o.staticCatalog != "" {
		cat, err := loadCatalog(o.staticCatalog)
		if err != nil {
			return err
		}
		g.UseStaticCatalog(cat)
		log.Info("static_catalog_loaded", "file", o.staticCatalog, "replicas", len(cat.Replicas))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	go func() {
		if err := g.Run(ctx); err != nil {
			log.Error("catalog_refresher_stopped", "error", err.Error())
		}
	}()
	log.Info("gateway_started", "listen", ln.Addr().String(), "policy", g.Policy(),
		"seed", cfg.Gateway.Seed, "static", o.staticCatalog != "")
	err = obs.ServeListener(ctx, ln, g.Handler()) // returns nil on SIGTERM / SIGINT
	log.Info("gateway_stopped")
	return err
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
