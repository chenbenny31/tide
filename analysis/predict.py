#!/usr/bin/env python3
"""analysis/predict.py -- write analysis/predictions.json from the offline model.

The gateway's `random` policy draws from Go's RNG and the model draws from Python's,
so "seed 42" routes requests differently in the two. A single model seed is therefore
not a prediction for a single system run. This script runs the model over many seeds
for every configuration scripts/run_matrix.sh runs, and stores the median and the
[min, max] of each metric. analysis/summarize.py prints the range next to the measured
median and says whether the measurement falls inside it.

Metrics use the same definitions as summarize.py: warmup requests excluded, goodput
over the span of scheduled send times, linear-interpolation percentiles, and gap
failures = failed with upstream_unreachable (model: upstream_502) or stream_broken
(model: stream_error).

E3 replays only the requests scheduled in the first --e3-limit seconds and kills node-a
--fault-at seconds in, the same as scripts/run_matrix.sh e3.

Usage:  python3 analysis/predict.py [--window data/window.csv] [--rate 0.125]
                                    [--seeds 20] [--fault-at 60] [--e3-limit 240]
                                    [--out analysis/predictions.json]
"""
import argparse
import json
import os
import statistics
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import model  # noqa: E402
from summarize import percentile  # noqa: E402

PILOT_RATES = ["0.0625", "0.125", "0.25", "0.5", "1"]  # DESIGN.md section 12; rate_name = the rate
GAP_OUTCOMES = ("upstream_502", "stream_error")


def run_metrics(rows):
    m = [r for r in rows if r["seq"] >= model.WARMUP]
    ok = [r for r in m if r["outcome"] == "success"]
    span = max(r["send_s"] for r in m) - min(r["send_s"] for r in m)
    ttft = [(r["first_s"] - r["send_s"]) * 1000 for r in ok]
    return {
        "rejection_rate": 100 * sum(r["outcome"] == "rejected_429" for r in m) / len(m),
        "goodput_rps": len(ok) / span,
        "ttft_p50_ms": percentile(ttft, 50),
        "ttft_p95_ms": percentile(ttft, 95),
        "gap_failures": sum(r["outcome"] in GAP_OUTCOMES for r in m),
    }


def spread(values, digits):
    r = (lambda x: int(round(x))) if digits == 0 else (lambda x: round(x, digits))
    return {"median": r(statistics.median(values)), "min": r(min(values)), "max": r(max(values))}


def predict(window, rate, policy, replicas, seeds, keys, kill_at=None, limit_s=None):
    per_seed = []
    extra = []
    for seed in seeds:
        rows, info = model.run(window, rate, policy, replicas, seed, limit_s=limit_s, kill_at=kill_at)
        per_seed.append(run_metrics(rows))
        if kill_at is not None:
            extra.append(info["replica_ready_s"])
    digits = {"rejection_rate": 1, "goodput_rps": 3, "ttft_p50_ms": 0, "ttft_p95_ms": 0, "gap_failures": 0}
    values = {k: spread([s[k] for s in per_seed], digits[k]) for k in keys}
    if extra:
        # same name as the checker's analysis, so summarize.py can compare them
        values["replica_recovery_s"] = spread(extra, 1)
    return values


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--window", default=os.path.join(HERE, "..", "data", "window.csv"))
    ap.add_argument("--rate", type=float, default=0.125, help="bench.rate_e1")
    ap.add_argument("--seeds", type=int, default=20, help="model seeds 42 .. 42+n-1")
    ap.add_argument("--fault-at", type=float, default=60, help="FAULT_AT_S in scripts/run_matrix.sh")
    ap.add_argument("--step-scale", type=float, default=1.0,
                    help="multiply the per-step cost (20 ms + 2 ms x batch) by this, for sensitivity checks")
    ap.add_argument("--e3-limit", type=float, default=240, help="E3_LIMIT_S in scripts/run_matrix.sh")
    ap.add_argument("--out", default=os.path.join(HERE, "predictions.json"))
    args = ap.parse_args()
    model.B0_MS, model.B1_MS = 20.0 * args.step_scale, 2.0 * args.step_scale

    window = model.load(args.window)
    seeds = range(model.BASE_SEED, model.BASE_SEED + args.seeds)
    r = args.rate
    preds = []

    def add(match, values):
        preds.append({"match": match, "values": values})

    for name in PILOT_RATES:
        add({"experiment": "pilot", "policy": "random", "replicas": "2", "rate_name": name},
            predict(window, float(name), "random", 2, seeds, ["rejection_rate", "goodput_rps"]))
    for policy in ("random", "least_inflight"):
        add({"experiment": "e1", "policy": policy, "replicas": "2"},
            predict(window, r, policy, 2, seeds, ["rejection_rate", "goodput_rps", "ttft_p50_ms", "ttft_p95_ms"]))
    for mult in (2, 8):
        for n in (2, 4):
            add({"experiment": "e2", "replicas": str(n), "rate_name": f"{mult}x"},
                predict(window, r * mult, "least_inflight", n, seeds, ["rejection_rate", "goodput_rps"]))
    for policy in ("least_inflight", "random"):
        add({"experiment": "e3", "policy": policy, "fault": "agent"},
            predict(window, r, policy, 2, seeds, ["rejection_rate", "gap_failures"], kill_at=args.fault_at, limit_s=args.e3_limit))
    add({"experiment": "e3", "fault": "leader"},
        {"catalog_recovery_s": "1-2.5 (from Raft timeouts, not modelled)"})

    doc = {
        "source": (f"analysis/predict.py: offline model on {os.path.relpath(args.window, os.path.join(HERE, '..'))}, "
                   f"median and [min, max] over model seeds {seeds.start}-{seeds.stop - 1}, "
                   f"rate_e1 = {r}, E3 replays the first {args.e3_limit:g} s and kills node-a at {args.fault_at:g} s. rejection_rate is in percent. "
                   + (f"Step cost scaled by {args.step_scale:g}. " if args.step_scale != 1 else "")
                   + "Model and gateway RNGs differ, so compare a measurement with the range, not with one seed."),
        "predictions": preds,
    }
    with open(args.out, "w") as f:
        json.dump(doc, f, indent=1)
        f.write("\n")
    print(f"{len(preds)} predictions -> {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
