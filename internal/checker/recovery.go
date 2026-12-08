package checker

// E3 recovery times from a checker timeline (§12, "E3 measurements").
// All times are seconds from the kill.

// Event is one line of <run_id>.events.jsonl, written by scripts/fault.sh.
type Event struct {
	Event  string `json:"event"`   // kill | restart
	Kind   string `json:"kind"`    // leader | agent
	Target string `json:"target"`  // s2, node-a, ...
	WallTs int64  `json:"wall_ts"` // unix ms, bench host clock
}

type Recovery struct {
	Kind   string `json:"kind"`
	Target string `json:"target"`
	KillMs int64  `json:"kill_ms"`

	// Leader kill: first successful GET /v1/catalog after the kill from a
	// scheduler other than the killed one (the old leader may still answer a
	// poll or two before the signal lands).
	CatalogRecoveryS *float64 `json:"catalog_recovery_s"`
	// Agent kill: first catalog after the kill that no longer lists a replica on
	// the dead node (the end of the gap).
	GapS *float64 `json:"gap_s"`
	// Agent kill: first catalog after the gap with `replicas` ready replicas,
	// none on the dead node.
	ReplicaRecoveryS *float64 `json:"replica_recovery_s"`

	Polls      int `json:"polls"`      // lines read
	Violations int `json:"violations"` // broken rules over the whole run; must be 0
}

// Analyze computes the recovery times for one kill. replicas is the desired count (2 in E3).
// A time is nil if it never happened in the timeline.
func Analyze(lines []Line, kill Event, replicas int) Recovery {
	r := Recovery{Kind: kill.Kind, Target: kill.Target, KillMs: kill.WallTs, Polls: len(lines)}
	since := func(ms int64) *float64 { s := float64(ms-kill.WallTs) / 1000; return &s }

	for _, l := range lines {
		r.Violations += l.Violations()
		if l.WallMs <= kill.WallTs || !l.CatalogOK {
			continue
		}
		switch kill.Kind {
		case "leader":
			if r.CatalogRecoveryS == nil && l.Scheduler != kill.Target {
				r.CatalogRecoveryS = since(l.WallMs)
			}
		case "agent":
			onDead := 0
			for _, e := range l.Catalog {
				if e.NodeID == kill.Target {
					onDead++
				}
			}
			if r.GapS == nil && onDead == 0 {
				r.GapS = since(l.WallMs)
			}
			if r.GapS != nil && r.ReplicaRecoveryS == nil && onDead == 0 && len(l.Catalog) >= replicas {
				r.ReplicaRecoveryS = since(l.WallMs)
			}
		}
	}
	return r
}
