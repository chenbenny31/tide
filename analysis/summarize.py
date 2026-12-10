#!/usr/bin/env python3
"""Summarize replay runs into per-run metrics and per-configuration tables.

Reads every <run>.csv in the results directory together with its
<run>.csv.meta.json (written by cmd/replay), and writes:

  <out>/runs.csv   one row per run: rejection rate, goodput, TTFT, failures by cause
  <out>/table.md   one row per configuration: median and [min, max] over reps,
                   next to the offline model's prediction where one exists

Standard library only, so it runs on the bench host without a virtualenv.

    python3 analysis/summarize.py results/ --out analysis/out

Definitions (shared with internal/replay/summary.go):
  measured        requests with warmup=0 (use --include-warmup to keep all)
  rejection rate  HTTP 429 / measured
  goodput         ok / (last - first scheduled send among measured), requests/s
  TTFT            successful requests only; percentiles by linear interpolation
  gap failures    failed rows whose code says the request reached a dead or
                  replaced replica: upstream_unreachable, stream_broken,
                  unknown_replica, stale_generation
"""
import argparse
import csv
import glob
import json
import math
import os
import statistics
import sys

GAP_CODES = {"upstream_unreachable", "stream_broken", "unknown_replica", "stale_generation"}
GROUP_KEYS = ["experiment", "policy", "replicas", "rate_name", "fault"]
# From `checker -analyze` (E3), which run_matrix.sh writes to <run>.recovery.json.
RECOVERY_KEYS = ["catalog_recovery_s", "gap_s", "replica_recovery_s", "violations"]

HERE = os.path.dirname(os.path.abspath(__file__))


def percentile(xs, p):
    """Linear interpolation between closest ranks (numpy default, Go replay.Percentile)."""
    if not xs:
        return float("nan")
    s = sorted(xs)
    pos = p / 100 * (len(s) - 1)
    lo, hi = math.floor(pos), math.ceil(pos)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def num(v, cast=float):
    return cast(v) if v not in ("", None) else None


def load_run(csv_path):
    meta_path = csv_path + ".meta.json"
    meta = {}
    if os.path.exists(meta_path):
        with open(meta_path) as f:
            meta = json.load(f)
    rows = []
    with open(csv_path, newline="") as f:
        reader = csv.DictReader(f)
        if not {"request_id", "outcome", "scheduled_s"} <= set(reader.fieldnames or []):
            return None, None  # not a replay CSV (e.g. a runs.csv summary under the results dir)
        for r in reader:
            rows.append({
                "request_id": r["request_id"],
                "warmup": r["warmup"] == "1",
                "input_tokens": int(r["input_tokens"]),
                "output_tokens": int(r["output_tokens"]),
                "scheduled_s": float(r["scheduled_s"]),
                "sent_s": float(r["sent_s"]),
                "sent_unix_ms": int(r["sent_unix_ms"]),
                "http_status": num(r["http_status"], int),
                "outcome": r["outcome"],
                "error_code": r["error_code"],
                "replica_id": r["replica_id"],
                "ttft_ms": num(r["ttft_ms"]),
                "latency_ms": float(r["latency_ms"]),
                "tokens": int(r["tokens"]),
                "itl_mean_ms": num(r["itl_mean_ms"]),
            })
    return meta, rows


def summarize_run(meta, rows, include_warmup=False):
    m = [r for r in rows if include_warmup or not r["warmup"]]
    labels = meta.get("labels", {}) or {}
    out = {"run_id": meta.get("run_id") or (rows[0]["request_id"] if rows else "")}
    for k in GROUP_KEYS + ["rep", "seed"]:
        out[k] = labels.get(k, "")
    if not out["rate_name"] and meta.get("rate"):
        out["rate_name"] = str(meta["rate"])
    out["rate"] = meta.get("rate", "")

    n = len(m)
    ok = [r for r in m if r["outcome"] == "ok"]
    rej = [r for r in m if r["outcome"] == "rejected"]
    failed = [r for r in m if r["outcome"] == "failed"]
    span = (max(r["scheduled_s"] for r in m) - min(r["scheduled_s"] for r in m)) if n > 1 else 0
    ttft = [r["ttft_ms"] for r in ok if r["ttft_ms"] is not None]
    itl = [r["itl_mean_ms"] for r in ok if r["itl_mean_ms"] is not None]
    by_code = {}
    for r in failed:
        by_code[r["error_code"]] = by_code.get(r["error_code"], 0) + 1

    out.update({
        "measured": n,
        "ok": len(ok),
        "rejected": len(rej),
        "failed": len(failed),
        "rejection_rate": len(rej) / n if n else float("nan"),
        "goodput_rps": len(ok) / span if span > 0 else float("nan"),
        "ttft_p50_ms": percentile(ttft, 50),
        "ttft_p95_ms": percentile(ttft, 95),
        "itl_p50_ms": percentile(itl, 50),
        "gap_failures": sum(v for k, v in by_code.items() if k in GAP_CODES),
        "failed_by_code": json.dumps(by_code, sort_keys=True),
        "max_send_lag_ms": max(((r["sent_s"] - r["scheduled_s"]) * 1000 for r in rows), default=0.0),
    })

    # E3: the fault script records when it struck (label fault_unix_ms); measure the
    # data-path gap as the time from the fault to the last gap failure.
    fault_ms = num(labels.get("fault_unix_ms", ""), int)
    out["fault_to_last_gap_failure_s"] = float("nan")
    if fault_ms:
        gaps = [r for r in failed if r["error_code"] in GAP_CODES and r["sent_unix_ms"] >= fault_ms - 60_000]
        if gaps:
            out["fault_to_last_gap_failure_s"] = (max(r["sent_unix_ms"] for r in gaps) - fault_ms) / 1000
    return out


RUN_COLUMNS = ["run_id"] + GROUP_KEYS + ["rep", "seed", "rate", "measured", "ok", "rejected", "failed",
                                         "rejection_rate", "goodput_rps", "ttft_p50_ms", "ttft_p95_ms",
                                         "itl_p50_ms", "gap_failures", "failed_by_code",
                                         "fault_to_last_gap_failure_s", "max_send_lag_ms"] + RECOVERY_KEYS


def load_all(results_dir, include_warmup=False):
    runs = []
    for path in sorted(glob.glob(os.path.join(results_dir, "**", "*.csv"), recursive=True)):
        meta, rows = load_run(path)
        if rows is None:
            continue
        if not rows:
            print(f"skip empty {path}", file=sys.stderr)
            continue
        meta.setdefault("run_id", os.path.basename(path)[:-4])
        run = summarize_run(meta, rows, include_warmup)
        run.update(load_recovery(path[:-len(".csv")] + ".recovery.json"))
        runs.append(run)
    return runs


def load_recovery(path):
    """Recovery times and violation count from the checker, or {} if the run has none."""
    if not os.path.exists(path):
        return {}
    with open(path) as f:
        r = json.load(f)
    return {k: (float("nan") if r.get(k) is None else r[k]) for k in RECOVERY_KEYS}


def group(runs):
    groups = {}
    for r in runs:
        key = tuple(r[k] for k in GROUP_KEYS)
        groups.setdefault(key, []).append(r)
    return groups


def med_range(vals, fmt):
    vals = [v for v in vals if v is not None and not (isinstance(v, float) and math.isnan(v))]
    if not vals:
        return "n/a"
    med = statistics.median(vals)
    if len(vals) == 1:
        return fmt.format(med)
    return f"{fmt.format(med)} [{fmt.format(min(vals))}, {fmt.format(max(vals))}]"


def load_predictions():
    path = os.path.join(HERE, "predictions.json")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return json.load(f)["predictions"]


def prediction_for(key, preds):
    k = dict(zip(GROUP_KEYS, key))
    for p in preds:
        if all(str(k.get(f, "")) == str(v) for f, v in p["match"].items()):
            return p
    return None


def measured_median(rs, key):
    # rejection_rate is a fraction in runs and a percentage in predictions.json
    scale = 100 if key == "rejection_rate" else 1
    vals = [r[key] * scale for r in rs if isinstance(r.get(key), (int, float)) and not math.isnan(r[key])]
    return statistics.median(vals) if vals else None


def format_prediction(p, rs, recovery=False):
    """One cell: "name median [min, max] in range|outside" for model ranges, "name=value" otherwise."""
    if not p:
        return ""
    parts = []
    for name, v in p["values"].items():
        if (name in RECOVERY_KEYS) != recovery:
            continue  # recovery times go in the E3 recovery table, everything else in the main one
        if not isinstance(v, dict):
            parts.append(f"{name}={v}")
            continue
        text = f"{name} {v['median']} [{v['min']}, {v['max']}]"
        got = measured_median(rs, name) if rs and name in rs[0] else None
        if got is not None:
            text += " in range" if v["min"] <= got <= v["max"] else " outside"
        parts.append(text)
    return "; ".join(parts)


def write_table(runs, path):
    preds = load_predictions()
    lines = ["| " + " | ".join(GROUP_KEYS) + " | runs | rejection rate | goodput (rps) | TTFT p50 ms | TTFT p95 ms "
             "| gap failures | model prediction |",
             "|" + "---|" * (len(GROUP_KEYS) + 7)]
    for key, rs in sorted(group(runs).items()):
        p = prediction_for(key, preds)
        pred = format_prediction(p, rs)
        lines.append("| " + " | ".join(str(k) for k in key) + f" | {len(rs)} | "
                     + med_range([r["rejection_rate"] * 100 for r in rs], "{:.1f}%") + " | "
                     + med_range([r["goodput_rps"] for r in rs], "{:.2f}") + " | "
                     + med_range([r["ttft_p50_ms"] for r in rs], "{:.0f}") + " | "
                     + med_range([r["ttft_p95_ms"] for r in rs], "{:.0f}") + " | "
                     + med_range([r["gap_failures"] for r in rs], "{:.0f}") + f" | {pred} |")
    with open(path, "w") as f:
        f.write("Median over reps, [min, max] in brackets. Warmup requests excluded unless noted.\n"
                "Model predictions are the median [min, max] over model seeds (analysis/predict.py); "
                "\"in range\" means the measured median falls inside.\n\n")
        f.write("\n".join(lines) + "\n")
        e3 = recovery_table(runs, preds)
        if e3:
            f.write("\nE3 recovery from the checker timeline, seconds from the kill. "
                    "catalog = the new leader serves the catalog again; gap = the catalog drops the dead replica; "
                    "replica = a replacement replica is ready.\n\n" + "\n".join(e3) + "\n")


def recovery_table(runs, preds):
    runs = [r for r in runs if "violations" in r]
    if not runs:
        return []
    lines = ["| fault | policy | runs | catalog recovery s | gap s | replica recovery s | violations "
             "| last gap failure s | model prediction |", "|" + "---|" * 9]
    for key, rs in sorted(group(runs).items()):
        k = dict(zip(GROUP_KEYS, key))
        lines.append(f"| {k['fault']} | {k['policy']} | {len(rs)} | "
                     + med_range([r["catalog_recovery_s"] for r in rs], "{:.2f}") + " | "
                     + med_range([r["gap_s"] for r in rs], "{:.1f}") + " | "
                     + med_range([r["replica_recovery_s"] for r in rs], "{:.1f}") + " | "
                     + str(sum(r["violations"] for r in rs if not math.isnan(r["violations"]))) + " | "
                     + med_range([r["fault_to_last_gap_failure_s"] for r in rs], "{:.1f}") + " | "
                     + format_prediction(prediction_for(key, preds), rs, recovery=True) + " |")
    return lines


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results", help="directory of replay CSVs (searched recursively)")
    ap.add_argument("--out", default=os.path.join(HERE, "out"))
    ap.add_argument("--include-warmup", action="store_true")
    args = ap.parse_args()

    runs = load_all(args.results, args.include_warmup)
    if not runs:
        sys.exit(f"no runs found under {args.results}")
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "runs.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=RUN_COLUMNS, extrasaction="ignore")
        w.writeheader()
        for r in runs:
            w.writerow({k: (f"{v:.6g}" if isinstance(v, float) else v) for k, v in r.items()})
    write_table(runs, os.path.join(args.out, "table.md"))
    with open(os.path.join(args.out, "table.md")) as f:
        print(f.read())
    print(f"{len(runs)} runs -> {args.out}/runs.csv, {args.out}/table.md", file=sys.stderr)


if __name__ == "__main__":
    main()
