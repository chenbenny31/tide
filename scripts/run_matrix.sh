#!/usr/bin/env bash
# Run TIDE experiments end to end: fresh cluster -> leader -> desired replicas ->
# ready -> replay (-> fault) -> CSV. One CSV + meta per run under $RESULTS.
# E1 follows §12: only its first run gets a fresh cluster; between E1 runs the
# harness restarts only the gateway with the next policy and seed and waits until
# both agents report 0 active sequences.
#
#   scripts/run_matrix.sh pilot        # rate sweep with random routing, 2 replicas, 5 rates
#   scripts/run_matrix.sh e1|e2|e3     # one experiment (6 / 12 / 9 runs)
#   scripts/run_matrix.sh all          # e1 + e2 + e3 = 27 runs
#   scripts/run_matrix.sh one <experiment> <policy> <replicas> <rate_name> <rate> <rep> [fault]
#
# Environment:
#   TIDE_TARGET   local (docker compose, default) | native (plain processes via scripts/native.sh,
#                 no Docker) | aws (run on the bench instance)
#   PILOT_RATE    the pilot rate factor (default: bench.rate_e1 from the config, else 0.125)
#   REPS          replicates per configuration (default 3); rep = 1..REPS, seed = 42 + rep
#                 (the pilot is rep 0, seed 42)
#   FAULT_AT_S    seconds into an E3 replay when the fault strikes (default 60)
#   E3_LIMIT_S    E3 replays only the requests scheduled in the first E3_LIMIT_S seconds (default 240)
#   RESULTS       output directory (default results/<UTC date>; on aws /opt/tide/results/<UTC date>)
#   LIMIT         replay only the first N requests (smoke tests)
#   IDLE_S        idle time after a fresh cluster is ready (default 10, §12)
#
# E3 faults: if scripts/fault.sh exists (WS2), it is called as
#   scripts/fault.sh <leader|agent> <target> --target $TIDE_TARGET --events <run>.events.jsonl
# and must print the kill time in unix ms on its last line. Otherwise this script
# kills the container itself. Either way the time is stored in the run's meta
# labels as fault_unix_ms, measured on this host's clock.
#
# E3 also records the checker timeline (<run>.checker.jsonl) and the fault events
# (<run>.events.jsonl), and writes `checker -analyze` to <run>.recovery.json:
# recovery times from the kill and the number of invariant violations.
#
# On aws, copy scripts/, config/, data/ and analysis/ to the bench host; the
# harness reads the config and the trace window there.
set -euo pipefail
cd "$(dirname "$0")/.."

TARGET=${TIDE_TARGET:-local}
REPS=${REPS:-3}
FAULT_AT_S=${FAULT_AT_S:-60}
E3_LIMIT_S=${E3_LIMIT_S:-240}
case "$TARGET" in local|native|aws) ;; *) echo "TIDE_TARGET must be local, native or aws" >&2; exit 2 ;; esac
if [ "$TARGET" != aws ]; then
  RESULTS=${RESULTS:-results/$(date -u +%Y%m%d)}
else
  # the replay and checker containers mount /opt/tide/results at the same path
  RESULTS=${RESULTS:-/opt/tide/results/$(date -u +%Y%m%d)}
fi
LIMIT=${LIMIT:-0}
IDLE_S=${IDLE_S:-10}
REUSE=   # set after an E1 run: the next E1 run restarts only the gateway
mkdir -p "$RESULTS"

# Plain functions instead of associative arrays: macOS ships bash 3.2.
SCHEDULERS="s1 s2 s3"
if [ "$TARGET" != aws ]; then
  # native uses the same ports on localhost; scripts/native.sh swaps in its own config
  CONFIG=config/tide.local.yaml
  sched_addr() { case $1 in s1) echo localhost:8101 ;; s2) echo localhost:8102 ;; s3) echo localhost:8103 ;; esac; }
  agent_host() { case $1 in node-a) echo agent-a ;; node-b) echo agent-b ;; esac; }
  agent_addr() { case $1 in node-a) echo localhost:8201 ;; node-b) echo localhost:8202 ;; esac; }
  GATEWAY_ADDR=localhost:8080
else
  CONFIG=config/tide.aws.yaml
  sched_addr() { case $1 in s1) echo 10.42.1.11:8101 ;; s2) echo 10.42.1.12:8102 ;; s3) echo 10.42.1.13:8103 ;; esac; }
  agent_host() { case $1 in node-a) echo 10.42.1.21 ;; node-b) echo 10.42.1.22 ;; esac; }
  agent_addr() { case $1 in node-a) echo 10.42.1.21:8201 ;; node-b) echo 10.42.1.22:8202 ;; esac; }
  GATEWAY_IP=10.42.1.30
  GATEWAY_ADDR=$GATEWAY_IP:8080
  source /etc/tide/role.env   # TIDE_IMAGE
fi

cfg_get() {  # cfg_get bench.rate_e1
  python3 - "$CONFIG" "$1" <<'PY'
import re, sys
path, key = sys.argv[1], sys.argv[2].split(".")
section = None
for line in open(path):
    m = re.match(r"^(\w+):\s*$", line)
    if m: section = m.group(1); continue
    m = re.match(r"^\s+(\w+):\s*([^#\s]+)", line)
    if m and section == key[0] and m.group(1) == key[1]:
        print(m.group(2).strip('"')); break
PY
}

PILOT_RATE=${PILOT_RATE:-$(cfg_get bench.rate_e1)}
if [ -z "$PILOT_RATE" ] || [ "$(python3 -c "print(float('$PILOT_RATE') <= 0)")" = True ]; then
  PILOT_RATE=0.125
fi
mul() { python3 -c "print(repr($1 * $2))"; }
now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
log() { echo "[$(date -u +%H:%M:%S)] $*" >&2; }

# ---------- cluster control ----------

ssh_host() { ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 "ec2-user@$1" "${@:2}"; }

cluster_fresh() {  # cluster_fresh POLICY SEED
  local policy=$1 seed=$2
  log "fresh cluster policy=$policy seed=$seed"
  if [ "$TARGET" = local ]; then
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    TIDE_POLICY=$policy TIDE_SEED=$seed docker compose up -d --quiet-pull \
      s1 s2 s3 agent-a agent-b gateway prometheus >/dev/null
  elif [ "$TARGET" = native ]; then
    scripts/native.sh up "$policy" "$seed"
  else
    local all=(10.42.1.11 10.42.1.12 10.42.1.13 10.42.1.21 10.42.1.22 "$GATEWAY_IP")
    for ip in "${all[@]}"; do ssh_host "$ip" sudo tidectl stop >/dev/null & done; wait
    for ip in 10.42.1.11 10.42.1.12 10.42.1.13; do ssh_host "$ip" sudo tidectl wipe >/dev/null & done; wait
    for ip in 10.42.1.11 10.42.1.12 10.42.1.13 10.42.1.21 10.42.1.22; do ssh_host "$ip" sudo tidectl start >/dev/null & done; wait
    ssh_host "$GATEWAY_IP" sudo tidectl start "POLICY=$policy" "SEED=$seed" >/dev/null
  fi
}

# gateway_restart POLICY SEED: E1 between runs (§12) keeps the cluster and restarts
# only the gateway with the next policy and seed.
gateway_restart() {
  local policy=$1 seed=$2
  log "restart gateway policy=$policy seed=$seed (cluster kept)"
  if [ "$TARGET" = local ]; then
    TIDE_POLICY=$policy TIDE_SEED=$seed docker compose up -d --no-deps --force-recreate gateway >/dev/null 2>&1
  elif [ "$TARGET" = native ]; then
    scripts/native.sh gateway "$policy" "$seed"
  else
    ssh_host "$GATEWAY_IP" sudo tidectl restart "POLICY=$policy" "SEED=$seed" >/dev/null
  fi
  for _ in $(seq 1 60); do
    curl -sf -m 1 -o /dev/null "http://$GATEWAY_ADDR/healthz" && return
    sleep 0.5
  done
  log "gateway not healthy after 30 s"; return 1
}

# wait_idle: until both agents report 0 active sequences (the last run's streams are done)
wait_idle() {
  local n=1
  for _ in $(seq 1 120); do
    n=0
    for node in node-a node-b; do
      n=$((n + $(curl -sf -m 2 "http://$(agent_addr "$node")/v1/replicas" \
        | python3 -c 'import json,sys; print(sum(r["active"] for r in json.load(sys.stdin)))' 2>/dev/null || echo 1)))
    done
    [ "$n" -eq 0 ] && return
    sleep 0.5
  done
  log "agents still report $n active sequences after 60 s"; return 1
}

# leader_id prints the id of the scheduler that reports itself leader, or nothing.
leader_id() {
  for id in $SCHEDULERS; do
    if curl -sf -m 1 "http://$(sched_addr "$id")/v1/state" | python3 -c \
      'import json,sys; sys.exit(0 if json.load(sys.stdin)["raft"]["role"]=="leader" else 1)' 2>/dev/null; then
      echo "$id"; return
    fi
  done
}

wait_leader() {
  for _ in $(seq 1 120); do
    local id; id=$(leader_id)
    if [ -n "$id" ]; then echo "$id"; return; fi
    sleep 0.5
  done
  log "no leader after 60 s"; return 1
}

# wait_nodes LEADER_ID: until both agents are alive in the leader's state. Placement
# spreads replicas over the alive nodes, so asking for replicas before node-a's
# first heartbeat puts both on node-b, and an E3 agent kill then hits no replica.
wait_nodes() {
  for _ in $(seq 1 120); do
    curl -sf -m 2 "http://$(sched_addr "$1")/v1/state" | python3 -c '
import json, sys
nodes = json.load(sys.stdin)["state"]["nodes"]
sys.exit(0 if all(nodes.get(n, {}).get("status") == "alive" for n in ("node-a", "node-b")) else 1)
' 2>/dev/null && return
    sleep 0.5
  done
  log "node-a and node-b not both alive after 60 s"; return 1
}

set_desired() {  # set_desired LEADER_ID N
  curl -sf -m 5 -X POST -H 'Content-Type: application/json' \
    -d "{\"replicas\": $2}" "http://$(sched_addr "$1")/v1/desired" >/dev/null
}

wait_ready() {  # wait_ready LEADER_ID N
  local n=0
  for _ in $(seq 1 240); do
    n=$(curl -sf -m 2 "http://$(sched_addr "$1")/v1/catalog" \
      | python3 -c 'import json,sys; print(len(json.load(sys.stdin)["replicas"]))' 2>/dev/null || echo 0)
    if [ "$n" -ge "$2" ]; then return; fi
    sleep 0.5
  done
  log "only $n of $2 replicas ready after 120 s"; return 1
}

kill_scheduler() {  # kill_scheduler ID
  if [ "$TARGET" = local ]; then docker compose kill -s KILL "$1" >/dev/null
  elif [ "$TARGET" = native ]; then scripts/native.sh kill "$1"
  else ssh_host "$(sched_addr "$1" | cut -d: -f1)" sudo tidectl kill >/dev/null; fi
}

kill_agent() {  # kill_agent NODE_ID
  if [ "$TARGET" = local ]; then docker compose kill -s KILL "$(agent_host "$1")" >/dev/null
  elif [ "$TARGET" = native ]; then scripts/native.sh kill "$1"
  else ssh_host "$(agent_host "$1")" sudo tidectl kill >/dev/null; fi
}

# fault KIND EVENTS_FILE -> prints the kill time (unix ms, this host's clock)
fault() {
  local kind=$1 events=$2 target
  if [ "$kind" = leader ]; then target=$(leader_id); else target=node-a; fi
  if [ -x scripts/fault.sh ]; then
    scripts/fault.sh "$kind" "$target" --target "$TARGET" --events "$events" | tail -n 1
    return
  fi
  if [ "$kind" = leader ]; then kill_scheduler "$target"; else kill_agent "$target"; fi
  local t; t=$(now_ms)
  printf '{"event":"kill","kind":"%s","target":"%s","wall_ts":%s}\n' "$kind" "$target" "$t" >> "$events"
  log "fault: killed $kind $target at $t"
  echo "$t"
}

# e3_limit RATE -> how many requests of the window are scheduled in the first E3_LIMIT_S seconds
e3_limit() {
  python3 - "$(cfg_get bench.trace_window)" "$1" "$E3_LIMIT_S" <<'PY'
import csv, sys
path, rate, limit = sys.argv[1], float(sys.argv[2]), float(sys.argv[3])
print(sum(float(r["arrival_s"]) / rate <= limit for r in csv.DictReader(open(path))))
PY
}

bench() {  # bench CMD ARGS...: run a binary on the bench host (replay, checker)
  if [ "$TARGET" = local ]; then
    docker compose --profile bench run --rm -T bench "$@"
  elif [ "$TARGET" = native ]; then
    scripts/native.sh run "$@"
  else
    docker run --rm --network host --user "$(id -u):$(id -g)" -v /opt/tide/results:/opt/tide/results "$TIDE_IMAGE" "$@"
  fi
}

replay() {  # replay LIMIT ARGS...
  local n=$1; shift
  local extra=()
  [ "$n" -gt 0 ] && extra=(-limit "$n")
  bench replay -config "$CONFIG" ${extra[@]+"${extra[@]}"} "$@"
}

# ---------- one run ----------

one() {  # one EXPERIMENT POLICY REPLICAS RATE_NAME RATE REP [FAULT]
  local exp=$1 policy=$2 replicas=$3 rate_name=$4 rate=$5 rep=$6 fault_kind=${7:-none}
  local seed=$((42 + rep))
  local run="${exp}-${policy}-r${replicas}-${rate_name}-${fault_kind}-rep${rep}"
  local out="$RESULTS/$run.csv"
  if [ -f "$out" ]; then log "skip $run (exists)"; return; fi

  local leader
  if [ "$exp" = e1 ] && [ "$REUSE" = "e1-r$replicas" ]; then
    gateway_restart "$policy" "$seed"
    leader=$(wait_leader)
    wait_idle
    sleep 1.5   # > catalog_refresh_ms, so the new gateway routes to every replica
  else
    cluster_fresh "$policy" "$seed"
    leader=$(wait_leader)
    wait_nodes "$leader"
    set_desired "$leader" "$replicas"
    wait_ready "$leader" "$replicas"
    sleep "$IDLE_S"   # §12: idle 10 s after the catalog is ready
  fi
  # only the next E1 run may keep this cluster: the run below leaves it healthy
  if [ "$exp" = e1 ]; then REUSE="e1-r$replicas"; else REUSE=; fi
  log "run $run (leader $leader, rate $rate)"

  local fault_file="$RESULTS/.$run.fault"
  local limit=$LIMIT
  rm -f "$fault_file"
  if [ "$fault_kind" != none ]; then
    local n; n=$(e3_limit "$rate")
    if [ "$limit" -eq 0 ] || [ "$n" -lt "$limit" ]; then limit=$n; fi
    rm -f "$RESULTS/$run.events.jsonl"
    # record until a minute after the kill: recovery takes about 10 s
    bench checker -config "$CONFIG" -out "$RESULTS/$run.checker.jsonl" -duration "$((FAULT_AT_S + 60))s" \
      > "$RESULTS/.$run.checker.log" 2>&1 &
    ( sleep "$FAULT_AT_S"; fault "$fault_kind" "$RESULTS/$run.events.jsonl" > "$fault_file" ) &
  fi

  replay "$limit" -rate "$rate" -out "$out" -run-id "$run" \
    -label "experiment=$exp" -label "policy=$policy" -label "replicas=$replicas" \
    -label "rate_name=$rate_name" -label "rep=$rep" -label "seed=$seed" -label "fault=$fault_kind" \
    || log "replay exited non-zero for $run"
  wait

  if [ -s "$fault_file" ]; then
    python3 - "$out.meta.json" "$(tr -d '[:space:]' < "$fault_file")" <<'PY'
import json, sys
path, t = sys.argv[1], sys.argv[2]
m = json.load(open(path))
m.setdefault("labels", {})["fault_unix_ms"] = t
json.dump(m, open(path, "w"), indent=2)
PY
    rm -f "$fault_file"
  fi
  if [ "$fault_kind" != none ]; then
    bench checker -analyze "$RESULTS/$run.checker.jsonl" -events "$RESULTS/$run.events.jsonl" \
      -replicas "$replicas" > "$RESULTS/$run.recovery.json" \
      || log "checker reports violations or failed for $run (see $RESULTS/$run.recovery.json)"
    log "recovery $(cat "$RESULTS/$run.recovery.json")"
  fi
}

# ---------- experiments ----------

pilot() {
  for r in 0.0625 0.125 0.25 0.5 1; do
    one pilot random 2 "$r" "$r" 0
  done
  python3 analysis/summarize.py "$RESULTS" --out "$RESULTS/summary" | grep -E '^\| (pilot|experiment)' || true
}

e1() {
  for rep in $(seq 1 "$REPS"); do
    for policy in random least_inflight; do
      one e1 "$policy" 2 1x "$PILOT_RATE" "$rep"
    done
  done
}

e2() {
  for rep in $(seq 1 "$REPS"); do
    for mult in 2 8; do
      for n in 2 4; do
        one e2 least_inflight "$n" "${mult}x" "$(mul "$PILOT_RATE" "$mult")" "$rep"
      done
    done
  done
}

e3() {
  for rep in $(seq 1 "$REPS"); do
    one e3 least_inflight 2 1x "$PILOT_RATE" "$rep" leader
    for policy in least_inflight random; do
      one e3 "$policy" 2 1x "$PILOT_RATE" "$rep" agent
    done
  done
}

case "${1:-}" in
  pilot|e1|e2|e3) "$1" ;;
  all) e1; e2; e3 ;;
  one) shift; one "$@" ;;
  *) awk 'NR > 1 && /^set -euo/ { exit } NR > 1' "$0"; exit 2 ;;
esac
log "done; results in $RESULTS (summarize: python3 analysis/summarize.py $RESULTS)"
