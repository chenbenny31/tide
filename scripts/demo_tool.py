#!/usr/bin/env python3
"""scripts/demo_tool.py -- what scripts/demo.sh prints: cluster status, one streamed
request, and live timelines of a leader kill and an agent kill.

Standard library only. It talks to the schedulers and the gateway on localhost, which
works for both the Docker cluster and the native one (same ports).

  demo_tool.py status                       schedulers, nodes, replicas, catalog
  demo_tool.py wait-leader                  until one scheduler is leader
  demo_tool.py wait-ready N                 until the catalog lists N replicas
  demo_tool.py stream [--input 400] [--output 60]
  demo_tool.py leader-failover OLD --since-ms T
  demo_tool.py agent-failover NODE --since-ms T
  demo_tool.py load-summary results/demo/load.csv
"""
import argparse
import csv
import json
import sys
import threading
import time
import urllib.error
import urllib.request

SCHEDULERS = {"s1": "localhost:8101", "s2": "localhost:8102", "s3": "localhost:8103"}
GATEWAY = "localhost:8080"
GAP_CODES = {"upstream_unreachable", "stream_broken", "unknown_replica", "stale_generation"}

BOLD, DIM, GREEN, RED, YELLOW, RESET = "\033[1m", "\033[2m", "\033[32m", "\033[31m", "\033[33m", "\033[0m"
if not sys.stdout.isatty():
    BOLD = DIM = GREEN = RED = YELLOW = RESET = ""


def now_ms():
    return int(time.time() * 1000)


def get_json(addr, path, timeout=1.0):
    try:
        with urllib.request.urlopen(f"http://{addr}{path}", timeout=timeout) as r:
            return json.load(r)
    except (OSError, ValueError, urllib.error.URLError):
        return None


def states():
    """{id: StateResponse or None} for every scheduler."""
    out = {}
    threads = []
    for sid, addr in SCHEDULERS.items():
        def poll(sid=sid, addr=addr):
            out[sid] = get_json(addr, "/v1/state")
        t = threading.Thread(target=poll)
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    return out


def leader(sts=None):
    sts = sts if sts is not None else states()
    for sid in SCHEDULERS:
        st = sts.get(sid)
        if st and st["raft"]["role"] == "leader":
            return sid, st
    return None, None


def catalog(lid):
    cat = get_json(SCHEDULERS[lid], "/v1/catalog", timeout=2.0) if lid else None
    return cat["replicas"] if cat else None


# ---------- status ----------

def cmd_status(_args):
    sts = states()
    lid, lst = leader(sts)
    parts = []
    for sid in SCHEDULERS:
        st = sts.get(sid)
        if st is None:
            parts.append(f"{sid} {RED}down{RESET}")
        else:
            r = st["raft"]
            color = GREEN if r["role"] == "leader" else ""
            parts.append(f"{color}{sid} {r['role']}{RESET} {DIM}term {r['term']}, applied {r['applied_index']}{RESET}")
    print(f"{BOLD}schedulers{RESET}  " + "   ".join(parts))
    if not lst:
        print(f"{BOLD}leader{RESET}      {YELLOW}none yet{RESET}")
        return
    s = lst["state"]
    nodes = []
    for nid in sorted(s["nodes"]):
        n = s["nodes"][nid]
        color = GREEN if n["status"] == "alive" else RED
        used = sum(1 for b in s["bindings"].values() if b["node_id"] == nid)
        nodes.append(f"{nid} {color}{n['status']}{RESET} {DIM}{used}/{n['slots']} slots{RESET}")
    print(f"{BOLD}nodes{RESET}       " + ("   ".join(nodes) if nodes else f"{DIM}no heartbeats yet{RESET}"))
    reps = []
    for rid in sorted(s["replicas"]):
        r = s["replicas"][rid]
        b = s["bindings"].get(rid)
        where = f" on {b['node_id']}" if b else ""
        color = GREEN if r["status"] == "ready" else YELLOW
        reps.append(f"{rid} {color}{r['status']}{RESET}{where} {DIM}gen {r['generation']}{RESET}")
    print(f"{BOLD}replicas{RESET}    desired {s['desired']}: " + ("   ".join(reps) if reps else "none"))
    cat = catalog(lid)
    if cat is not None:
        listed = ", ".join(f"{c['replica_id']}@{c['node_id']}" for c in cat) or "empty"
        print(f"{BOLD}catalog{RESET}     {len(cat)} routable: {listed}  {DIM}(what the gateway routes to){RESET}")


# ---------- waits ----------

def cmd_wait_leader(args):
    t0 = time.time()
    while time.time() - t0 < args.timeout:
        lid, st = leader()
        if lid:
            print(f"leader {GREEN}{lid}{RESET} (term {st['raft']['term']}) after {time.time() - t0:.1f} s")
            return
        time.sleep(0.2)
    sys.exit(f"no leader after {args.timeout:g} s")


def cmd_wait_ready(args):
    t0 = time.time()
    while time.time() - t0 < args.timeout:
        lid, _ = leader()
        cat = catalog(lid)
        if cat is not None and len(cat) >= args.n:
            print(f"{len(cat)} replicas ready after {time.time() - t0:.1f} s: "
                  + ", ".join(f"{c['replica_id']} on {c['node_id']}" for c in cat))
            return
        time.sleep(0.25)
    sys.exit(f"catalog did not reach {args.n} replicas in {args.timeout:g} s")


# ---------- requests ----------

_seq = [0]
_seq_lock = threading.Lock()


def generate(input_tokens, output_tokens, on_token=None, timeout=30.0):
    """One request through the gateway. Returns (outcome, detail, replica, ttft_ms, tokens)."""
    with _seq_lock:
        _seq[0] += 1
        rid = f"demo-{_seq[0]:04d}"
    body = json.dumps({"request_id": rid, "input_tokens": input_tokens, "output_tokens": output_tokens}).encode()
    req = urllib.request.Request(f"http://{GATEWAY}/v1/generate", data=body, method="POST", headers={
        "Content-Type": "application/json", "Accept": "text/event-stream", "X-Tide-Request-ID": rid})
    t0 = time.time()
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        try:
            code = json.load(e).get("code", "")
        except ValueError:
            code = ""
        return ("rejected" if e.code == 429 else "failed"), f"{e.code} {code}".strip(), None, None, 0
    except OSError as e:
        return "failed", f"gateway unreachable ({e})", None, None, 0
    replica = resp.headers.get("X-Tide-Replica")
    ttft, tokens, event = None, 0, None
    try:
        for raw in resp:
            line = raw.decode().rstrip("\n")
            if line.startswith("event: "):
                event = line[7:]
            elif line.startswith("data: "):
                data = json.loads(line[6:])
                if event == "token":
                    if ttft is None:
                        ttft = (time.time() - t0) * 1000
                    tokens += 1
                    if on_token:
                        on_token(tokens)
                elif event == "done":
                    return "ok", "", replica, ttft, tokens
                elif event == "error":
                    return "failed", f"stream error {data.get('code', '')}", replica, ttft, tokens
        return "failed", "stream_broken", replica, ttft, tokens
    except OSError:
        return "failed", "stream_broken", replica, ttft, tokens
    finally:
        resp.close()


def cmd_stream(args):
    t0 = time.time()
    print(f"POST /v1/generate  input {args.input} tokens, output {args.output} tokens")
    sys.stdout.write("  ")

    def tick(n):
        sys.stdout.write("." if n % 50 else "|")
        sys.stdout.flush()

    outcome, detail, replica, ttft, tokens = generate(args.input, args.output, on_token=tick)
    print()
    if outcome == "ok":
        print(f"  {GREEN}ok{RESET}: {tokens} tokens from {replica}, first token after {ttft:.0f} ms, "
              f"done after {(time.time() - t0) * 1000:.0f} ms")
    else:
        print(f"  {RED}{outcome}{RESET}: {detail}")


class Prober:
    """Sends one short request through the gateway every `every` seconds and tallies outcomes."""

    def __init__(self, since_ms, every=0.25):
        self.since_ms, self.every = since_ms, every
        self.results = []  # (t_s, outcome, detail)
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.threads = []

    def _one(self):
        t = (now_ms() - self.since_ms) / 1000
        outcome, detail, replica, _, _ = generate(200, 20, timeout=10)
        with self.lock:
            self.results.append((t, outcome, detail or replica or ""))

    def _loop(self):
        while not self.stop.is_set():
            th = threading.Thread(target=self._one, daemon=True)
            th.start()
            self.threads.append(th)
            self.stop.wait(self.every)

    def start(self):
        threading.Thread(target=self._loop, daemon=True).start()
        return self

    def finish(self):
        self.stop.set()
        for th in self.threads:
            th.join(timeout=12)
        tally = {}
        for _, outcome, detail in self.results:
            key = outcome if outcome == "ok" else f"{outcome} ({detail})"
            tally[key] = tally.get(key, 0) + 1
        fails = sorted(t for t, o, _ in self.results if o == "failed")
        parts = [f"{GREEN if k == 'ok' else RED}{v} {k}{RESET}" for k, v in sorted(tally.items())]
        print(f"  probe requests through the gateway: " + ", ".join(parts))
        if fails:
            print(f"  failures were sent between +{fails[0]:.1f} s and +{fails[-1]:.1f} s")


def stamp(since_ms):
    return f"{DIM}+{(now_ms() - since_ms) / 1000:5.1f} s{RESET}"


def cmd_leader_failover(args):
    probe = Prober(args.since_ms).start()
    seen = {}
    t_end = time.time() + args.timeout
    new = None
    while time.time() < t_end:
        sts = states()
        for sid in SCHEDULERS:
            st = sts.get(sid)
            view = "down" if st is None else f"{st['raft']['role']} (term {st['raft']['term']})"
            if seen.get(sid) != view:
                seen[sid] = view
                print(f"  {stamp(args.since_ms)}  {sid} {view}")
        lid, st = leader(sts)
        if lid and lid != args.old and new is None:
            new = (lid, st["raft"]["term"], (now_ms() - args.since_ms) / 1000)
        if new and catalog(new[0]) is not None:
            print(f"  {GREEN}new leader {new[0]} (term {new[1]}) {new[2]:.1f} s after the kill; "
                  f"it serves the catalog again after {(now_ms() - args.since_ms) / 1000:.1f} s{RESET}")
            break
        time.sleep(0.1)
    else:
        print(f"  {RED}no new leader within {args.timeout:g} s{RESET}")
    time.sleep(1.0)
    probe.finish()


def cmd_agent_failover(args):
    probe = Prober(args.since_ms).start()
    last = {}
    lost_seen = False
    t_end = time.time() + args.timeout
    while time.time() < t_end:
        lid, st = leader()
        if not st:
            time.sleep(0.2)
            continue
        s = st["state"]
        view = {}
        for nid, n in s["nodes"].items():
            view[f"node {nid}"] = n["status"]
        for rid, r in s["replicas"].items():
            b = s["bindings"].get(rid)
            view[f"replica {rid}"] = f"{r['status']}" + (f" on {b['node_id']} gen {r['generation']}" if b else "")
        cat = catalog(lid)
        if cat is not None:
            view["catalog"] = ", ".join(f"{c['replica_id']}@{c['node_id']}" for c in cat) or "empty"
        for k in sorted(view):
            if last and last.get(k) != view[k]:
                print(f"  {stamp(args.since_ms)}  {k}: {last.get(k, '-')} -> {view[k]}")
        last = view
        if s["nodes"].get(args.node, {}).get("status") == "lost":
            lost_seen = True
        if lost_seen and cat is not None and len(cat) >= s["desired"]:
            print(f"  {GREEN}recovered: {len(cat)} of {s['desired']} replicas routable again, "
                  f"{(now_ms() - args.since_ms) / 1000:.1f} s after the kill{RESET}")
            break
        time.sleep(0.2)
    else:
        print(f"  {RED}not recovered within {args.timeout:g} s{RESET}")
    time.sleep(1.0)
    probe.finish()


def cmd_load_summary(args):
    try:
        rows = list(csv.DictReader(open(args.csv)))
    except OSError as e:
        sys.exit(f"no load results: {e}")
    out = {}
    gap = 0
    for r in rows:
        key = r["outcome"] if r["outcome"] != "failed" else f"failed ({r['error_code']})"
        out[key] = out.get(key, 0) + 1
        gap += r["outcome"] == "failed" and r["error_code"] in GAP_CODES
    parts = [f"{v} {k}" for k, v in sorted(out.items())]
    print(f"  {len(rows)} requests: " + ", ".join(parts))
    print(f"  gap failures (sent to a dead replica before the catalog dropped it): {gap}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    sub.add_parser("status").set_defaults(fn=cmd_status)
    p = sub.add_parser("wait-leader")
    p.add_argument("--timeout", type=float, default=60)
    p.set_defaults(fn=cmd_wait_leader)
    p = sub.add_parser("wait-ready")
    p.add_argument("n", type=int)
    p.add_argument("--timeout", type=float, default=60)
    p.set_defaults(fn=cmd_wait_ready)
    p = sub.add_parser("stream")
    p.add_argument("--input", type=int, default=400)
    p.add_argument("--output", type=int, default=60)
    p.set_defaults(fn=cmd_stream)
    p = sub.add_parser("leader-failover")
    p.add_argument("old")
    p.add_argument("--since-ms", type=int, required=True)
    p.add_argument("--timeout", type=float, default=20)
    p.set_defaults(fn=cmd_leader_failover)
    p = sub.add_parser("agent-failover")
    p.add_argument("node")
    p.add_argument("--since-ms", type=int, required=True)
    p.add_argument("--timeout", type=float, default=30)
    p.set_defaults(fn=cmd_agent_failover)
    p = sub.add_parser("load-summary")
    p.add_argument("csv")
    p.set_defaults(fn=cmd_load_summary)
    args = ap.parse_args()
    args.fn(args)


if __name__ == "__main__":
    main()
