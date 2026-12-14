"""Figures for the TIDE experiments report. Run from the repo root: python3 submission/report-src/figs.py"""
import csv, json, statistics, sys
import matplotlib
matplotlib.use("svg")
import matplotlib.pyplot as plt

RUNS = "docs/results-aws-20261212/summary/runs.csv"
PRED = "analysis/predictions.json"
OUT = "submission/report-src/"
INK, BODY, TEAL, LIGHT, ORANGE, LINE = "#12202E", "#4A5866", "#0B756F", "#9FB8B4", "#B5541A", "#D5DEDB"
plt.rcParams.update({"font.family": "Inter", "font.size": 9, "axes.edgecolor": INK, "axes.labelcolor": INK,
                     "xtick.color": INK, "ytick.color": BODY, "axes.spines.top": False, "axes.spines.right": False,
                     "svg.fonttype": "none", "axes.titlesize": 10, "axes.titleweight": 600})
rows = list(csv.DictReader(open(RUNS)))
preds = json.load(open(PRED))["predictions"]

def runs(**m):
    return [r for r in rows if all(r[k] == v for k, v in m.items())]
def vals(rs, k, scale=1):
    return [float(r[k]) * scale for r in rs]
def pred(match, key):
    for p in preds:
        if all(p["match"].get(k) == v for k, v in match.items()) and set(p["match"]) <= set(match) | {"replicas"}:
            v = p["values"].get(key)
            if isinstance(v, dict):
                return v
    return None

def bars(ax, xs, groups, colors, labels=None, fmt="{:.2f}", width=0.36, offsets=None):
    for i, (x, (v, rng), c) in enumerate(zip(xs, groups, colors)):
        med = statistics.median(v)
        ax.bar(x, med, width, color=c, zorder=2)
        ax.scatter([x] * len(v), v, s=10, color=INK, zorder=3)
        if rng:
            ax.errorbar(x + width * 0.3, rng["median"], yerr=[[rng["median"] - rng["min"]], [rng["max"] - rng["median"]]],
                        fmt="D", ms=3.5, color=ORANGE, ecolor=ORANGE, capsize=3, lw=1.4, zorder=4)
        ax.text(x, max(v + ([rng["max"]] if rng else [])) * 1.02 + 0.01 * ax.get_ylim()[1], fmt.format(med),
                ha="center", va="bottom", fontsize=8.5, color=INK, fontweight=600)

# ---- Figure 1: E1 ----
fig, axes = plt.subplots(1, 2, figsize=(6.6, 2.4))
pol = [("random", LIGHT), ("least_inflight", TEAL)]
for ax, key, scale, title, fmt, top in [(axes[0], "rejection_rate", 100, "Rejection rate (%)", "{:.1f}%", 21),
                                        (axes[1], "goodput_rps", 1, "Goodput (requests/s)", "{:.3f}", 0.7)]:
    ax.set_ylim(0, top)
    groups = []
    for p, _ in pol:
        rs = runs(experiment="e1", policy=p)
        groups.append((vals(rs, key, scale), pred({"experiment": "e1", "policy": p}, key)))
    bars(ax, [0, 1], groups, [c for _, c in pol], fmt=fmt)
    ax.set_xticks([0, 1], [p for p, _ in pol]); ax.set_title(title, loc="left")
    ax.grid(axis="y", color=LINE, lw=0.6, zorder=0)
fig.tight_layout(); fig.savefig(OUT + "fig1_e1.svg")

# ---- Figure 2: E2 ----
fig, ax = plt.subplots(figsize=(6.6, 2.5))
xs, groups, colors = [], [], []
for gi, rate in enumerate(["2x", "8x"]):
    for ri, (n, c) in enumerate([("2", LIGHT), ("4", TEAL)]):
        rs = runs(experiment="e2", replicas=n, rate_name=rate)
        xs.append(gi * 1.2 + (ri - 0.5) * 0.42)
        groups.append((vals(rs, "goodput_rps"), pred({"experiment": "e2", "replicas": n, "rate_name": rate}, "goodput_rps")))
        colors.append(c)
ax.set_ylim(0, 2.6)
ax.grid(axis="y", color=LINE, lw=0.6, zorder=0)
bars(ax, xs, groups, colors, width=0.38)
ax.hlines(1.294, -0.5, 0.5, colors=ORANGE, linestyles="dashed", lw=1.2, zorder=3)
ax.text(-0.5, 1.33, "offered 1.29 req/s", color=ORANGE, fontsize=8)
ax.set_xticks([0, 1.2], ["2× E1 rate (0.25× trace)", "8× E1 rate (1× trace)"])
ax.set_title("Goodput (requests/s), least_inflight", loc="left")
from matplotlib.patches import Patch
from matplotlib.lines import Line2D
ax.legend(handles=[Patch(color=LIGHT, label="2 replicas"), Patch(color=TEAL, label="4 replicas"),
                   Line2D([], [], marker="o", ls="", color=INK, ms=3, label="each run"),
                   Line2D([], [], marker="D", ls="", color=ORANGE, ms=3.5, label="model, 20 seeds")],
          frameon=False, fontsize=8, loc="upper left", ncol=4, bbox_to_anchor=(0.0, 1.0))
fig.tight_layout(); fig.savefig(OUT + "fig2_e2.svg")

# ---- Figure 3: E3 ----
fig, (a, b) = plt.subplots(1, 2, figsize=(6.6, 2.4), gridspec_kw={"width_ratios": [1.45, 1]})
cfg = [("leader kill\nleast_inflight", runs(experiment="e3", fault="leader")),
       ("agent kill\nleast_inflight", runs(experiment="e3", fault="agent", policy="least_inflight")),
       ("agent kill\nrandom", runs(experiment="e3", fault="agent", policy="random"))]
for i, (name, rs) in enumerate(cfg):
    y = 2 - i
    if "leader" in name:
        v = vals(rs, "catalog_recovery_s"); m = statistics.median(v)
        a.barh(y, m, 0.5, color=TEAL); a.text(max(v) + 0.3, y, f"catalog back {m:.2f} s", va="center", fontsize=8)
        a.scatter(v, [y] * 3, s=9, color=INK, zorder=3)
    else:
        g = vals(rs, "gap_s"); rr = vals(rs, "replica_recovery_s")
        gm, rm = statistics.median(g), statistics.median(rr)
        a.barh(y, gm, 0.5, color=ORANGE); a.barh(y, rm - gm, 0.5, left=gm, color=LIGHT)
        a.scatter(g, [y] * 3, s=9, color=INK, zorder=3); a.scatter(rr, [y] * 3, s=9, color=INK, zorder=3)
        a.text(max(rr) + 0.3, y, f"ready {rm:.1f} s", va="center", fontsize=8)
a.set_yticks([2, 1, 0], [n for n, _ in cfg]); a.set_xlim(0, 10); a.set_xlabel("seconds after SIGKILL")
a.set_title("Recovery (orange: dead replica still routable)", loc="left")
a.grid(axis="x", color=LINE, lw=0.6, zorder=0)
names = ["leader\nLI", "agent\nLI", "agent\nrandom"]
sb, uu = [], []
for _, rs in cfg:
    fb = [json.loads(r["failed_by_code"]) if r["failed_by_code"].startswith("{") else {} for r in rs]
    sb.append(sum(d.get("stream_broken", 0) for d in fb) / 3)
    uu.append(sum(d.get("upstream_unreachable", 0) for d in fb) / 3)
b.bar(range(3), sb, 0.55, color=INK, label="stream broken (in flight)")
b.bar(range(3), uu, 0.55, bottom=sb, color=ORANGE, label="502 upstream unreachable (new)")
for i in range(3):
    b.text(i, sb[i] + uu[i] + 0.15, f"{sb[i] + uu[i]:.1f}", ha="center", fontsize=8.5, fontweight=600)
b.set_xticks(range(3), names); b.set_ylim(0, 14); b.set_title("Failed requests per run", loc="left")
b.legend(frameon=False, fontsize=7.5, loc="upper left")
b.grid(axis="y", color=LINE, lw=0.6, zorder=0)
fig.tight_layout(); fig.savefig(OUT + "fig3_e3.svg")
print("ok", sb, uu)
