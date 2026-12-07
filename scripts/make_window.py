#!/usr/bin/env python3
"""Cut a replay window from the Azure LLM Inference 2023 trace (stdlib only).

Input:  AzureLLMInferenceTrace_conv.csv (TIMESTAMP, ContextTokens, GeneratedTokens)
        from https://github.com/Azure/AzurePublicDataset (data/ folder).
Output: the replayer's trace format, one row per request:
        request_id, arrival_s, input_tokens, output_tokens

Pick the window either by --start (row index into the trace) or with --search,
which slides a window of --n requests over the trace and keeps the one whose
mean prompt and output lengths are closest to the targets. Stats are printed to
stderr either way so the window can be checked against the proposal (§6).

    python3 scripts/make_window.py --trace AzureLLMInferenceTrace_conv.csv \
        --search --out data/window.csv

The default targets are the window described in the proposal: 400 requests over
76.5 s, mean prompt 1,112 tokens, mean output 274, 6% of prompts over 4,000.
"""
import argparse
import csv
import sys
from datetime import datetime


def load(path):
    rows = []
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            ts = r["TIMESTAMP"].strip()
            # the trace has 7 fractional digits; datetime takes at most 6
            if "." in ts:
                head, frac = ts.split(".", 1)
                ts = head + "." + frac[:6]
            rows.append((datetime.fromisoformat(ts).timestamp(),
                         int(r["ContextTokens"]), int(r["GeneratedTokens"])))
    rows.sort(key=lambda x: x[0])
    return rows


def stats(win, max_new_tokens):
    n = len(win)
    span = win[-1][0] - win[0][0]
    ins = [w[1] for w in win]
    outs = [min(w[2], max_new_tokens) for w in win]
    return {
        "requests": n,
        "span_s": span,
        "mean_input": sum(ins) / n,
        "mean_output": sum(outs) / n,
        "share_input_gt_4000": sum(1 for x in ins if x > 4000) / n,
        "max_input": max(ins),
        "max_output": max(outs),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--trace", required=True)
    ap.add_argument("--out", required=True)
    ap.add_argument("--n", type=int, default=400)
    ap.add_argument("--start", type=int, default=None, help="row index of the first request")
    ap.add_argument("--search", action="store_true", help="pick the window closest to the targets")
    ap.add_argument("--target-input", type=float, default=1112)
    ap.add_argument("--target-output", type=float, default=274)
    ap.add_argument("--target-span", type=float, default=76.5, help="seconds; 0 ignores it")
    ap.add_argument("--target-long", type=float, default=0.06,
                    help="share of prompts over 4000 tokens; negative ignores it")
    ap.add_argument("--max-new-tokens", type=int, default=1024,
                    help="sim.max_new_tokens; outputs are clipped to it in the stats only")
    ap.add_argument("--kv-budget", type=int, default=12288,
                    help="sim.kv_budget_tokens; requests that can never fit are dropped")
    args = ap.parse_args()

    rows = load(args.trace)
    # SPEC-GAP(§11): a request whose prompt plus output cap exceeds the KV budget can
    # never be admitted and would show up as a permanent 429 that no policy can fix.
    # We drop those before windowing and report how many.
    fit = [r for r in rows if r[1] + min(r[2], args.max_new_tokens) <= args.kv_budget]
    dropped = len(rows) - len(fit)
    if len(fit) < args.n:
        sys.exit(f"trace has only {len(fit)} usable rows, need {args.n}")

    if args.start is not None:
        start = args.start
    elif args.search:
        best, start = None, 0
        for i in range(0, len(fit) - args.n + 1):
            s = stats(fit[i:i + args.n], args.max_new_tokens)
            score = (abs(s["mean_input"] - args.target_input) / args.target_input
                      + abs(s["mean_output"] - args.target_output) / args.target_output)
            if args.target_span > 0:
                score += abs(s["span_s"] - args.target_span) / args.target_span
            if args.target_long >= 0:
                score += abs(s["share_input_gt_4000"] - args.target_long) / max(args.target_long, 0.01)
            if best is None or score < best:
                best, start = score, i
    else:
        sys.exit("pass --start or --search")

    win = fit[start:start + args.n]
    if len(win) < args.n:
        sys.exit(f"--start {start} leaves only {len(win)} rows")
    t0 = win[0][0]
    with open(args.out, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["request_id", "arrival_s", "input_tokens", "output_tokens"])
        for k, (ts, inp, out) in enumerate(win, 1):
            w.writerow([f"q{k:04d}", f"{ts - t0:.3f}", inp, out])

    s = stats(win, args.max_new_tokens)
    print(f"window start index {start} (after dropping {dropped} rows that never fit the KV budget)", file=sys.stderr)
    for k, v in s.items():
        print(f"  {k:22s} {v:.3f}" if isinstance(v, float) else f"  {k:22s} {v}", file=sys.stderr)
    print(f"wrote {args.out}", file=sys.stderr)


if __name__ == "__main__":
    main()
