// Command scheduler runs one TIDE scheduler (design doc §7): the placement
// logic of internal/scheduler on a Raft-replicated store from internal/raftstore.
//
//	scheduler -config config/tide.local.yaml -id s1 [-log-level info]
//
// It serves HTTP on the port of this scheduler's cluster.schedulers http address
// and Raft on the port of its raft address, both on all interfaces. Raft data
// lives in <scheduler.data_dir>/<id>; wipe it for a fresh cluster.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"syscall"

	"tide/internal/config"
	"tide/internal/obs"
	"tide/internal/raftstore"
	"tide/internal/scheduler"
)

func main() {
	if err := run(os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, "scheduler:", err)
		os.Exit(1)
	}
}

type options struct {
	config   string
	id       string
	logLevel string
}

func parseArgs(args []string, stderr io.Writer) (options, error) {
	var o options
	fs := flag.NewFlagSet("scheduler", flag.ContinueOnError)
	fs.SetOutput(stderr)
	fs.StringVar(&o.config, "config", "config/tide.local.yaml", "config file")
	fs.StringVar(&o.id, "id", "", "scheduler id from cluster.schedulers (required)")
	fs.StringVar(&o.logLevel, "log-level", "info", "debug | info | warn | error")
	if err := fs.Parse(args); err != nil {
		return o, err
	}
	if fs.NArg() > 0 {
		return o, fmt.Errorf("unexpected arguments %q", fs.Args())
	}
	if o.id == "" {
		return o, errors.New("-id is required")
	}
	return o, nil
}

func run(args []string, stderr io.Writer) error {
	o, err := parseArgs(args, stderr)
	if err != nil {
		return err
	}
	cfg, err := config.Load(o.config)
	if err != nil {
		return err
	}
	me, ok := cfg.SchedulerByID(o.id)
	if !ok {
		return fmt.Errorf("-id %q is not in cluster.schedulers of %s", o.id, o.config)
	}
	_, port, err := net.SplitHostPort(me.HTTP)
	if err != nil {
		return fmt.Errorf("scheduler %s http %q: %w", me.ID, me.HTTP, err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return serve(ctx, cfg, me, ":"+port, o.logLevel)
}

// serve runs one scheduler until ctx ends: Raft store, HTTP API and the
// leadership loop. The store is closed last, after the server and the loop have
// stopped, so no request reaches a closed store.
func serve(ctx context.Context, cfg config.Config, me config.SchedulerEntry, listen, level string) error {
	log := obs.NewLogger(os.Stdout, obs.RoleScheduler, me.ID, obs.ParseLevel(level))

	// Bind HTTP first: if the port is taken we fail before touching Raft data.
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	store, err := raftstore.New(cfg, me.ID, log)
	if err != nil {
		ln.Close()
		return err
	}
	sched := scheduler.New(cfg, me.ID, store, log)
	log.Info("scheduler_started", "listen", ln.Addr().String(), "advertised", me.HTTP,
		"raft", me.Raft, "data_dir", cfg.Scheduler.DataDir)

	// The server and the leadership loop both stop when ctx ends; the first error ends both.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	errc := make(chan error, 2)
	go func() { errc <- obs.ServeListener(ctx, ln, sched.Handler()) }()
	go func() { errc <- sched.Run(ctx) }()

	err = <-errc
	cancel()
	if err2 := <-errc; err == nil {
		err = err2
	}
	if cerr := store.Close(); err == nil && cerr != nil && !errors.Is(cerr, context.Canceled) {
		err = fmt.Errorf("close raft store: %w", cerr)
	}
	log.Info("scheduler_stopped")
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}
