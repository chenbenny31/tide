#!/usr/bin/env python3
"""Generate every report figure from the replay CSVs (needs matplotlib).

    pip install -r analysis/requirements.txt
    python3 analysis/figures.py results/ --out analysis/out

Figures (PNG, written to --out):
  e1_rejection.png   rejection rate by routing policy, 2 replicas (median, min-max bars)
  e1_ttft.png        TTFT p50 and p95 by policy
  e2_goodput.png     goodput by replica count at each load level
  e3_failures.png    failed requests by cause for each fault and policy
  e3_timeline_<run>.png  per-request outcome against send time, fault marked

Every number comes from summarize.py's per-run metrics, so the table and the
figures always agree.
"""
import argparse
import json
import math
import os
import statistics
import sys

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import summarize  # noqa: E402

OUTCOME_COLORS = {"ok": "#2a9d8f", "rejected": "#e9c46a", "failed": "#e76f51"}
POLICY_ORDER = ["random", "least_inflight"]


def finite(vals):
    return [v for v in vals if v is not None and not (isinstance(v, float) and math.isnan(v))]


def med_err(vals):
    vals = finite(vals)
    if not vals:
        return float("nan"), (0, 0)
    m = statistics.median(vals)
    return m, (m - min(vals), max(vals) - m)


def bar_with_range(ax, labels, groups, scale=1.0, color="#457b9d"):
    meds, lo, hi = [], [], []
    for g in groups:
        m, (l, h) = med_err([v * scale for v in g])
        meds.append(m)
        lo.append(l)
        hi.append(h)
    ax.bar(labels, meds, yerr=[lo, hi], capsize=6, color=color)
    for i, (m, h) in enumerate(zip(meds, hi)):
        if not math.isnan(m):
            ax.annotate(f"{m:.1f}" if scale != 1 else f"{m:.2f}", (i, m + h), ha="center", va="bottom",
                        xytext=(0, 4), textcoords="offset points")


def fig_e1(runs, out):
    e1 = [r for r in runs if r["experiment"] == "e1"]
    if not e1:
        return
    pols = [p for p in POLICY_ORDER if any(r["policy"] == p for r in e1)]
    fig, ax = plt.subplots(figsize=(5, 4))
    bar_with_range(ax, pols, [[r["rejection_rate"] for r in e1 if r["policy"] == p] for p in pols], scale=100)
    ax.set_ylabel("rejected requests (%)")
    ax.set_title("E1: rejection rate by routing policy")
    fig.tight_layout()
    fig.savefig(os.path.join(out, "e1_rejection.png"), dpi=150)
    plt.close(fig)

    fig, ax = plt.subplots(figsize=(6, 4))
    width = 0.35
    for j, (key, label) in enumerate([("ttft_p50_ms", "p50"), ("ttft_p95_ms", "p95")]):
        meds, errs = zip(*[med_err([r[key] for r in e1 if r["policy"] == p]) for p in pols])
        xs = [i + (j - 0.5) * width for i in range(len(pols))]
        ax.bar(xs, meds, width, yerr=list(zip(*errs)), capsize=4, label=label)
    ax.set_xticks(range(len(pols)), pols)
    ax.set_ylabel("TTFT (ms)")
    ax.set_title("E1: time to first token")
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "e1_ttft.png"), dpi=150)
    plt.close(fig)


def fig_e2(runs, out):
    e2 = [r for r in runs if r["experiment"] == "e2"]
    if not e2:
        return
    rates = sorted({r["rate_name"] for r in e2}, key=lambda s: float(s.rstrip("x")) if s.rstrip("x").replace(".", "").isdigit() else s)
    reps = sorted({r["replicas"] for r in e2}, key=lambda s: int(s) if s.isdigit() else s)
    fig, ax = plt.subplots(figsize=(6, 4))
    width = 0.8 / max(len(reps), 1)
    for j, n in enumerate(reps):
        meds, errs = zip(*[med_err([r["goodput_rps"] for r in e2 if r["rate_name"] == rt and r["replicas"] == n])
                           for rt in rates])
        xs = [i + (j - (len(reps) - 1) / 2) * width for i in range(len(rates))]
        ax.bar(xs, meds, width, yerr=list(zip(*errs)), capsize=4, label=f"{n} replicas")
        for x, m in zip(xs, meds):
            if not math.isnan(m):
                ax.annotate(f"{m:.2f}", (x, m), ha="center", va="bottom", xytext=(0, 4), textcoords="offset points")
    ax.set_xticks(range(len(rates)), [f"{r} pilot rate" for r in rates])
    ax.set_ylabel("goodput (successful requests/s)")
    ax.set_title("E2: goodput vs replica count")
    ax.legend()
    fig.tight_layout()
    fig.savefig(os.path.join(out, "e2_goodput.png"), dpi=150)
    plt.close(fig)


def fig_e3(runs, out):
    e3 = [r for r in runs if r["experiment"] == "e3"]
    if not e3:
        return
    keys = sorted({(r["fault"], r["policy"]) for r in e3})
    codes = sorted({c for r in e3 for c in json.loads(r["failed_by_code"])})
    fig, ax = plt.subplots(figsize=(7, 4))
    bottom = [0.0] * len(keys)
    for c in codes:
        # total over reps, since the proposal reports gap failures summed across seeds
        vals = [sum(json.loads(r["failed_by_code"]).get(c, 0) for r in e3 if (r["fault"], r["policy"]) == k)
                for k in keys]
        ax.bar(range(len(keys)), vals, bottom=bottom, label=c)
        bottom = [b + v for b, v in zip(bottom, vals)]
    ax.set_xticks(range(len(keys)), [f"{f} kill\n{p}" for f, p in keys])
    ax.set_ylabel("failed requests (sum over reps)")
    ax.set_title("E3: failures by cause")
    if codes:
        ax.legend(fontsize=8)
    fig.tight_layout()
    fig.savefig(os.path.join(out, "e3_failures.png"), dpi=150)
    plt.close(fig)


def fig_timelines(results_dir, out):
    import glob
    for path in sorted(glob.glob(os.path.join(results_dir, "**", "*.csv"), recursive=True)):
        meta, rows = summarize.load_run(path)
        if not rows:
            continue
        labels = meta.get("labels", {}) or {}
        if labels.get("experiment") != "e3" or not rows:
            continue
        start = meta.get("start_unix_ms") or min(r["sent_unix_ms"] for r in rows)
        fig, ax = plt.subplots(figsize=(8, 3))
        for outcome, color in OUTCOME_COLORS.items():
            pts = [r for r in rows if r["outcome"] == outcome]
            ax.scatter([(r["sent_unix_ms"] - start) / 1000 for r in pts], [r["input_tokens"] for r in pts],
                       s=8, c=color, label=f"{outcome} ({len(pts)})")
        fault = labels.get("fault_unix_ms")
        if fault:
            ax.axvline((int(fault) - start) / 1000, color="k", ls="--", lw=1, label="fault")
        ax.set_xlabel("send time (s since run start)")
        ax.set_ylabel("prompt tokens")
        ax.set_title(f"{meta.get('run_id', os.path.basename(path))}: outcome per request")
        ax.legend(fontsize=7, loc="upper right")
        fig.tight_layout()
        fig.savefig(os.path.join(out, f"e3_timeline_{meta.get('run_id', 'run')}.png"), dpi=150)
        plt.close(fig)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("results")
    ap.add_argument("--out", default=os.path.join(summarize.HERE, "out"))
    ap.add_argument("--include-warmup", action="store_true")
    args = ap.parse_args()
    runs = summarize.load_all(args.results, args.include_warmup)
    if not runs:
        sys.exit(f"no runs found under {args.results}")
    os.makedirs(args.out, exist_ok=True)
    fig_e1(runs, args.out)
    fig_e2(runs, args.out)
    fig_e3(runs, args.out)
    fig_timelines(args.results, args.out)
    print("figures ->", args.out, file=sys.stderr)


if __name__ == "__main__":
    main()
