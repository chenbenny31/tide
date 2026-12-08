// Command checker records the E3 timeline and checks safety (WS2, §12).
//
// Record (run on the bench host, next to the replayer, so clocks match):
//
//	checker -config config/tide.local.yaml -out results/<run_id>.checker.jsonl [-duration 300s]
//
// Every 100 ms it calls GET /v1/state and GET /v1/catalog on all three
// schedulers and appends one JSON line per scheduler per poll (see
// checker.Line). It stops on Ctrl-C / SIGTERM or after -duration.
//
// Analyze (after the run):
//
//	checker -analyze results/<run_id>.checker.jsonl -events results/<run_id>.events.jsonl [-replicas 2]
//
// prints one JSON object with the recovery times (seconds from the kill) and
// the number of violations.
//
// Either way the exit status is 1 if any invariant was violated.
//
// SPEC-GAP(§12): "one JSON line per poll" could mean one line per poll for all
// three schedulers; we write one line per scheduler per poll, which keeps each
// line flat. Same information either way.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"tide/internal/api"
	"tide/internal/checker"
	"tide/internal/config"
)

func main() {
	cfgPath := flag.String("config", "config/tide.local.yaml", "TIDE config file")
	out := flag.String("out", "results/checker.jsonl", "timeline to write (record mode)")
	interval := flag.Duration("interval", 100*time.Millisecond, "poll interval")
	duration := flag.Duration("duration", 0, "stop after this long (0 = until Ctrl-C)")
	analyze := flag.String("analyze", "", "timeline to analyze instead of recording")
	events := flag.String("events", "", "events file from scripts/fault.sh (analyze mode)")
	replicas := flag.Int("replicas", 2, "desired replicas (analyze mode)")
	flag.Parse()

	var err error
	var violations int
	if *analyze != "" {
		violations, err = runAnalyze(*analyze, *events, *replicas)
	} else {
		violations, err = runRecord(*cfgPath, *out, *interval, *duration)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(1)
	}
	if violations > 0 {
		os.Exit(1)
	}
}

// ---------- record ----------

func runRecord(cfgPath, out string, interval, duration time.Duration) (int, error) {
	cfg, err := config.Load(cfgPath)
	if err != nil {
		return 0, err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, duration)
		defer cancel()
	}
	if err := os.MkdirAll(filepath.Dir(out), 0o755); err != nil {
		return 0, err
	}
	f, err := os.Create(out)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	w := bufio.NewWriter(f)
	enc := json.NewEncoder(w)

	// Longer than the poll interval: a /v1/catalog on a busy leader
	// (VerifyLeader + Barrier) can take more than 100 ms. A slow poll only
	// delays the next tick.
	client := &http.Client{Timeout: time.Second}
	chk := checker.New()
	polls, violations := 0, 0
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		now := time.Now().UnixMilli()
		for _, a := range pollAll(client, cfg.Cluster.Schedulers) {
			line := chk.Observe(now, a.id, a.state, a.catalog)
			violations += line.Violations()
			for _, v := range append(line.Invariants, line.Cross...) {
				fmt.Fprintf(os.Stderr, "VIOLATION %s: %s\n", a.id, v)
			}
			enc.Encode(line)
		}
		w.Flush()
		polls++

		select {
		case <-ctx.Done():
			fmt.Printf("checker: %d polls, %d violations, wrote %s\n", polls, violations, out)
			return violations, nil
		case <-tick.C:
		}
	}
}

type answer struct {
	id      string
	state   *api.StateResponse   // nil if /v1/state failed
	catalog *api.CatalogResponse // nil if /v1/catalog failed (followers answer 421)
}

// pollAll asks every scheduler for its state and catalog at the same time.
func pollAll(client *http.Client, scheds []config.SchedulerEntry) []answer {
	out := make([]answer, len(scheds))
	var wg sync.WaitGroup
	for i, s := range scheds {
		wg.Add(1)
		go func(i int, s config.SchedulerEntry) {
			defer wg.Done()
			out[i].id = s.ID
			var st api.StateResponse
			if getJSON(client, "http://"+s.HTTP+api.PathState, &st) {
				out[i].state = &st
			}
			var cat api.CatalogResponse
			if getJSON(client, "http://"+s.HTTP+api.PathCatalog, &cat) {
				out[i].catalog = &cat
			}
		}(i, s)
	}
	wg.Wait()
	return out
}

func getJSON(client *http.Client, url string, v any) bool {
	resp, err := client.Get(url)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	return resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(v) == nil
}

// ---------- analyze ----------

func runAnalyze(timeline, eventsPath string, replicas int) (int, error) {
	var lines []checker.Line
	if err := readJSONL(timeline, func(b []byte) error {
		var l checker.Line
		if err := json.Unmarshal(b, &l); err != nil {
			return err
		}
		lines = append(lines, l)
		return nil
	}); err != nil {
		return 0, err
	}
	if eventsPath == "" {
		return 0, fmt.Errorf("-analyze needs -events")
	}
	var kill *checker.Event
	if err := readJSONL(eventsPath, func(b []byte) error {
		var e checker.Event
		if err := json.Unmarshal(b, &e); err != nil {
			return err
		}
		if e.Event == "kill" {
			kill = &e // the last kill in the file
		}
		return nil
	}); err != nil {
		return 0, err
	}
	if kill == nil {
		return 0, fmt.Errorf("no kill event in %s", eventsPath)
	}
	r := checker.Analyze(lines, *kill, replicas)
	b, _ := json.Marshal(r)
	fmt.Println(string(b))
	return r.Violations, nil
}

func readJSONL(path string, each func([]byte) error) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for n := 1; sc.Scan(); n++ {
		if len(sc.Bytes()) == 0 {
			continue
		}
		if err := each(sc.Bytes()); err != nil {
			return fmt.Errorf("%s line %d: %w", path, n, err)
		}
	}
	return sc.Err()
}
