// Command agent runs a TIDE node agent (design doc §8): it hosts simulated
// replicas from internal/sim and heartbeats to the schedulers.
//
//	agent -config config/tide.local.yaml -node node-a [-listen :8201] [-log-level info]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"syscall"

	"tide/internal/agent"
	"tide/internal/config"
	"tide/internal/obs"
	"tide/internal/sim"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "agent:", err)
		os.Exit(1)
	}
}

func run() error {
	cfgPath := flag.String("config", "config/tide.local.yaml", "config file")
	nodeID := flag.String("node", "", "node id from cluster.nodes (required)")
	listen := flag.String("listen", "", "listen address (default: the port of this node's http address on all interfaces)")
	level := flag.String("log-level", "info", "debug | info | warn | error")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}
	node, ok := cfg.NodeByID(*nodeID)
	if !ok {
		return fmt.Errorf("-node %q is not in cluster.nodes of %s", *nodeID, *cfgPath)
	}
	addr := *listen
	if addr == "" {
		_, port, err := net.SplitHostPort(node.HTTP)
		if err != nil {
			return fmt.Errorf("node %s http %q: %w", node.ID, node.HTTP, err)
		}
		addr = ":" + port
	}

	log := obs.NewLogger(os.Stdout, obs.RoleAgent, node.ID, obs.ParseLevel(*level))
	a := agent.New(cfg, node.ID, sim.NewFactory(cfg.Sim), log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	log.Info("agent_started", "listen", ln.Addr().String(), "advertised", node.HTTP, "slots", node.Slots)

	// The server and the heartbeat loop both stop when ctx ends; the first error ends both.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errc := make(chan error, 2)
	go func() { errc <- obs.ServeListener(ctx, ln, a.Handler()) }()
	go func() { errc <- a.Run(ctx) }()

	err = <-errc
	cancel()
	if err2 := <-errc; err == nil {
		err = err2
	}
	log.Info("agent_stopped")
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
