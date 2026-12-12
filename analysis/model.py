#!/usr/bin/env python3
"""analysis/model.py -- offline model of the TIDE data path (DESIGN.md section 12).

It replays data/window.csv through a discrete-event model of
  - the simulated replica engine (section 9: admission, iteration loop, cost model),
  - the gateway routing policies (section 10: random, least_inflight, no retry),
  - the agent-kill timeline (sections 7 and 12: heartbeat, detector, reconcile, start).
There is no network, no Raft and no HTTP here. The numbers are predictions that the
real runs are checked against; they are not measurements of the system.

Usage:  python3 analysis/model.py data/window.csv [--json out.json]

analysis/predict.py imports this module to write analysis/predictions.json.
"""
import csv
import heapq
import json
import random
import sys

# ---- config/tide.local.yaml values used by the model (keep in sync with section 4) ----
A_MS, B0_MS, B1_MS = 0.06, 20.0, 2.0
MAX_ACTIVE, KV_BUDGET, MAX_NEW = 4, 12288, 1024
WARMUP = 50
HEARTBEAT_S, NODE_LOST_S, DETECTOR_S = 2.0, 6.0, 1.0
RECONCILE_S, REPLICA_START_S, CATALOG_REFRESH_S = 0.5, 2.0, 0.5
BASE_SEED = 42


class Seq:
    __slots__ = ("rid", "inp", "out", "emitted", "need", "dead")

    def __init__(self, rid, inp, out):
        self.rid, self.inp, self.out = rid, inp, out
        self.emitted, self.need, self.dead = 0, inp + MAX_NEW, False


class Engine:
    def __init__(self, name):
        self.name = name
        self.joining, self.active, self.cur = [], [], []
        self.reserved, self.busy, self.stopped = 0, False, False

    def live(self):
        return len(self.joining) + len(self.active) + len(self.cur)

    def admit(self, s):
        if self.stopped or self.live() >= MAX_ACTIVE:
            return "max_active"
        if self.reserved + s.need > KV_BUDGET:
            return "kv_budget"
        self.reserved += s.need
        self.joining.append(s)
        return None


def percentile(vals, p):
    if not vals:
        return float("nan")
    v = sorted(vals)
    k = (len(v) - 1) * p
    lo = int(k)
    hi = min(lo + 1, len(v) - 1)
    return v[lo] + (v[hi] - v[lo]) * (k - lo)


def run(window, rate, policy, replicas, seed, limit_s=None, kill_at=None):
    """Returns (rows, info). replicas: 2 -> one per node; 4 -> two per node."""
    rng = random.Random(seed)
    reqs = [(i, a / rate, inp, out) for i, (a, inp, out) in enumerate(window)]
    if limit_s is not None:
        reqs = [r for r in reqs if r[1] <= limit_s]
    engines = {}
    node_of = {}
    for k in range(replicas):                       # Place(): fewest bindings, tie by node id
        name = "r-%04d" % (k + 1)
        engines[name] = Engine(name)
        node_of[name] = "node-a" if k % 2 == 0 else "node-b"
    catalog = sorted(engines)
    inflight = {n: 0 for n in engines}
    rows = {}
    ev, cnt = [], 0

    def push(t, kind, payload):
        nonlocal cnt
        cnt += 1
        heapq.heappush(ev, (t, cnt, kind, payload))

    for r in reqs:
        push(r[1], "arrive", r)

    info = {}
    if kill_at is not None:
        hb_age = rng.uniform(0, HEARTBEAT_S)        # time since node-a's last heartbeat
        due = kill_at - hb_age + NODE_LOST_S         # silence exceeds node_lost_after
        lost = due + rng.uniform(0, DETECTOR_S)      # next detector tick
        gone = lost + rng.uniform(0, CATALOG_REFRESH_S)
        ready = lost + rng.uniform(0, RECONCILE_S) + REPLICA_START_S
        back = ready + rng.uniform(0, CATALOG_REFRESH_S)
        info = {"node_lost_s": lost - kill_at, "catalog_drops_dead_s": gone - kill_at,
                "replica_ready_s": ready - kill_at, "gateway_sees_new_s": back - kill_at}
        push(kill_at, "kill", None)
        push(gone, "drop", None)
        push(back, "readd", None)

    def start_iter(e, t):
        if e.busy or e.stopped or not (e.joining or e.active):
            return
        e.cur, e.joining = e.joining, []
        n = len(e.active) + len(e.cur)
        dur = (A_MS * sum(s.inp for s in e.cur) + B0_MS + B1_MS * n) / 1000.0
        e.busy = True
        push(t + dur, "iter", e)

    def finish(rid, t, outcome, rep=None):
        row = rows[rid]
        row["outcome"], row["done_s"] = outcome, t
        if rep is not None:
            inflight[rep] -= 1

    dead = set()
    while ev:
        t, _, kind, p = heapq.heappop(ev)
        if kind == "arrive":
            i, _, inp, out = p
            rows[i] = {"seq": i, "send_s": t, "input": inp, "output": out, "outcome": None,
                       "first_s": None, "done_s": None, "replica": ""}
            if not catalog:
                rows[i]["outcome"] = "unavailable_503"
                continue
            if policy == "random":
                rep = catalog[rng.randrange(len(catalog))]
            else:
                m = min(inflight[c] for c in catalog)
                tied = [c for c in catalog if inflight[c] == m]
                rep = tied[rng.randrange(len(tied))]
            rows[i]["replica"] = rep
            inflight[rep] += 1
            if rep in dead:                          # connection refused -> 502, no retry
                finish(i, t, "upstream_502", rep)
                continue
            e = engines[rep]
            s = Seq(i, inp, out)
            why = e.admit(s)
            if why:
                rows[i]["reject"] = why
                finish(i, t, "rejected_429", rep)
            else:
                start_iter(e, t)
        elif kind == "iter":
            e = p
            if e.stopped:
                continue
            e.busy = False
            keep = []
            for s in e.active + e.cur:
                if s.emitted == 0:
                    rows[s.rid]["first_s"] = t
                s.emitted += 1
                if s.emitted == s.out:
                    e.reserved -= s.need
                    finish(s.rid, t, "success", e.name)
                else:
                    keep.append(s)
            e.active, e.cur = keep, []
            start_iter(e, t)
        elif kind == "kill":
            for name, e in engines.items():
                if node_of[name] == "node-a" and not e.stopped:
                    e.stopped = True
                    dead.add(name)
                    for s in e.active + e.cur + e.joining:
                        finish(s.rid, t, "stream_error", name)
        elif kind == "drop":
            catalog = [c for c in catalog if c not in dead]
        elif kind == "readd":
            for name in sorted(dead):               # same replica id, new generation, on node-b
                engines[name] = Engine(name)
                inflight[name] = 0
                node_of[name] = "node-b"
            dead.clear()
            catalog = sorted(engines)
    return [rows[k] for k in sorted(rows)], info


def summarize(rows):
    m = [r for r in rows if r["seq"] >= WARMUP]
    n = len(m)
    ok = [r for r in m if r["outcome"] == "success"]
    w = max(r["send_s"] for r in m) - min(r["send_s"] for r in m)
    ttft = [(r["first_s"] - r["send_s"]) * 1000 for r in ok]
    itl = [(r["done_s"] - r["first_s"]) * 1000 / (r["output"] - 1) for r in ok if r["output"] > 1]
    rej = [r for r in m if r["outcome"] == "rejected_429"]
    return {
        "measured": n,
        "success_rate": len(ok) / n,
        "rate_429": len(rej) / n,
        "rej_max_active": sum(1 for r in rej if r.get("reject") == "max_active") / n,
        "rej_kv_budget": sum(1 for r in rej if r.get("reject") == "kv_budget") / n,
        "ttft_p50_ms": percentile(ttft, 0.5),
        "ttft_p95_ms": percentile(ttft, 0.95),
        "mean_itl_ms": sum(itl) / len(itl) if itl else float("nan"),
        "goodput_rps": len(ok) / w,
        "offered_rps": n / w,
    }


def med_range(vals):
    v = sorted(vals)
    return v[len(v) // 2], v[0], v[-1]


def fmt(vals, scale=1.0, nd=1):
    m, lo, hi = med_range([x * scale for x in vals])
    return "%.*f [%.*f-%.*f]" % (nd, m, nd, lo, nd, hi)


def load(path):
    with open(path, newline="") as f:
        return [(float(r["arrival_s"]), int(r["input_tokens"]), int(r["output_tokens"]))
                for r in csv.DictReader(f)]


PILOT_RATES = [0.0625, 0.125, 0.25, 0.5, 1]     # section 12 pilot grid
PILOT_TARGET = 0.20                              # pick the rate whose 429 rate is closest to 20%
E2_FACTORS = [2, 8]                              # r_E2 = 2 x r_E1 (overload) and 8 x r_E1 (saturation)
E3_FACTOR = 1                                    # r_E3 = r_E1
REPS = (1, 2, 3)                                 # gateway seed = 42 + rep


def main():
    window = load(sys.argv[1])
    out = {}

    print("== Pilot: 2 replicas, random, seed 42 ==")
    pilot = []
    for r in PILOT_RATES:
        s = summarize(run(window, r, "random", 2, BASE_SEED)[0])
        pilot.append({"rate": r, **s})
        print("r=%-7g offered %.2f rps  429 %.1f%% (max_active %.1f%%, kv_budget %.1f%%)  goodput %.2f rps"
              % (r, s["offered_rps"], 100 * s["rate_429"], 100 * s["rej_max_active"],
                 100 * s["rej_kv_budget"], s["goodput_rps"]))
    r1 = min(pilot, key=lambda p: (abs(p["rate_429"] - PILOT_TARGET), p["rate"]))["rate"]
    print("pilot pick r_E1 = %g" % r1)
    out["pilot"], out["r_e1"] = pilot, r1
    r3 = r1 * E3_FACTOR

    print("\n== E1: 2 replicas, rate %g, 3 reps (seed 42+rep); median [min-max] ==" % r1)
    out["e1"] = {}
    for pol in ("random", "least_inflight"):
        reps = [summarize(run(window, r1, pol, 2, BASE_SEED + k)[0]) for k in REPS]
        out["e1"][pol] = reps
        print("%-15s 429 %s %%  success %s %%  goodput %s rps  ttft_p50 %s ms  ttft_p95 %s ms  itl %s ms" % (
            pol, fmt([x["rate_429"] for x in reps], 100), fmt([x["success_rate"] for x in reps], 100),
            fmt([x["goodput_rps"] for x in reps], 1, 3), fmt([x["ttft_p50_ms"] for x in reps], 1, 0),
            fmt([x["ttft_p95_ms"] for x in reps], 1, 0), fmt([x["mean_itl_ms"] for x in reps])))
    same = [summarize(run(window, r1, "random", 2, BASE_SEED)[0])["rate_429"] for _ in REPS]
    out["e1_fixed_seed_429"] = same
    print("random with one fixed seed (42) on all 3 reps: 429 =", ["%.4f" % x for x in same])

    out["e2"] = {}
    for f in E2_FACTORS:
        r2 = r1 * f
        print("\n== E2: least_inflight, rate %g (%d x r_E1), 2 vs 4 replicas ==" % (r2, f))
        out["e2"][str(f)] = {}
        for n in (2, 4):
            reps = [summarize(run(window, r2, "least_inflight", n, BASE_SEED + k)[0]) for k in REPS]
            out["e2"][str(f)][str(n)] = reps
            print("%d replicas  goodput %s rps (offered %.2f)  429 %s %%  ttft_p95 %s ms" % (
                n, fmt([x["goodput_rps"] for x in reps], 1, 3), reps[0]["offered_rps"],
                fmt([x["rate_429"] for x in reps], 100), fmt([x["ttft_p95_ms"] for x in reps], 1, 0)))

    print("\n== E3 agent kill: rate %g, kill node-a at 60 s, limit 240 s ==" % r3)
    out["e3_agent"] = {}
    for pol in ("least_inflight", "random"):
        res = []
        for k in REPS:
            rows, info = run(window, r3, pol, 2, BASE_SEED + k, limit_s=240, kill_at=60)
            win = [r for r in rows if 50 <= r["send_s"] <= 90]
            fail = {}
            for r in win:
                if r["outcome"] != "success":
                    fail[r["outcome"]] = fail.get(r["outcome"], 0) + 1
            gap = [r for r in rows if 60 <= r["send_s"] < 60 + info["catalog_drops_dead_s"]]
            g502 = sum(1 for r in gap if r["outcome"] == "upstream_502")
            first_ok = min(r["send_s"] for r in rows if r["send_s"] > 60 and r["outcome"] == "success") - 60
            res.append({"sent_in_window": len(win), "failed": fail, "gap_sent": len(gap), "gap_502": g502,
                        "first_success_after_kill_s": first_ok, **info})
        out["e3_agent"][pol] = res
        for k, x in zip(REPS, res):
            print("%-15s rep%d  sent %d in [50,90] s, failed %s | sent before the catalog drops the dead replica "
                  "(%.1f s): %d, of which 502: %d | replica ready %.1f s | first success %.1f s" % (
                      pol, k, x["sent_in_window"], x["failed"], x["catalog_drops_dead_s"], x["gap_sent"],
                      x["gap_502"], x["replica_ready_s"], x["first_success_after_kill_s"]))
        print("%-15s total over 3 reps: %d of %d requests sent in the gap got 502" % (
            pol, sum(x["gap_502"] for x in res), sum(x["gap_sent"] for x in res)))

    if "--json" in sys.argv:
        with open(sys.argv[sys.argv.index("--json") + 1], "w") as f:
            json.dump(out, f, indent=1)


if __name__ == "__main__":
    main()
