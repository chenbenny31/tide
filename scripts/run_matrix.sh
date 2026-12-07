#!/usr/bin/env bash
# Run TIDE experiments end to end: fresh cluster -> leader -> desired replicas ->
# ready -> replay (-> fault) -> CSV. One CSV + meta per run under $RESULTS.
#
#   scripts/run_matrix.sh pilot        # rate sweep with random routing, 2 replicas
#   scripts/run_matrix.sh e1|e2|e3     # one experiment (6 / 12 / 9 runs)
#   scripts/run_matrix.sh all          # e1 + e2 + e3 = 27 runs
#   scripts/run_matrix.sh one <experiment> <policy> <replicas> <rate_name> <rate> <rep> [fault]
#
# Environment:
#   TIDE_TARGET   local (docker compose, default) | aws (run on the bench instance)
#   PILOT_RATE    the pilot rate factor (default: bench.rate_e1 from the config, else 0.125)
#   REPS          replicates per configuration (default 3); seed = 42 + rep
#   FAULT_AT_S    seconds into an E3 replay when the fault strikes (default 120)
#   RESULTS       output directory (default results/<UTC date>)
#   LIMIT         replay only the first N requests (smoke tests)
#
# E3 faults: if scripts/fault.sh exists (WS2), it is called as
#   scripts/fault.sh <leader|agent> <target>
# and must print the kill time in unix ms on its last line. Otherwise this script
# kills the container itself. Either way the time is stored in the run's meta
# labels as fault_unix_ms, measured on this host's clock.
set -euo pipefail
cd "$(dirname "$0")/.."

TARGET=${TIDE_TARGET:-local}
REPS=${REPS:-3}
FAULT_AT_S=${FAULT_AT_S:-120}
RESULTS=${RESULTS:-results/$(date -u +%Y%m%d)}
LIMIT=${LIMIT:-0}
mkdir -p "$RESULTS"

# Plain functions instead of associative arrays: macOS ships bash 3.2.
SCHEDULERS="s1 s2 s3"
if [ "$TARGET" = local ]; then
  CONFIG=config/tide.local.yaml
  sched_addr() { case $1 in s1) echo localhost:8101 ;; s2) echo localhost:8102 ;; s3) echo localhost:8103 ;; esac; }
  agent_host() { case $1 in node-a) echo agent-a ;; node-b) echo agent-b ;; esac; }
else
  CONFIG=config/tide.aws.yaml
  sched_addr() { case $1 in s1) echo 10.42.1.11:8101 ;; s2) echo 10.42.1.12:8102 ;; s3) echo 10.42.1.13:8103 ;; esac; }
  agent_host() { case $1 in node-a) echo 10.42.1.21 ;; node-b) echo 10.42.1.22 ;; esac; }
  GATEWAY_IP=10.42.1.30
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
  else
    local all=(10.42.1.11 10.42.1.12 10.42.1.13 10.42.1.21 10.42.1.22 "$GATEWAY_IP")
    for ip in "${all[@]}"; do ssh_host "$ip" sudo tidectl stop >/dev/null & done; wait
    for ip in 10.42.1.11 10.42.1.12 10.42.1.13; do ssh_host "$ip" sudo tidectl wipe >/dev/null & done; wait
    for ip in 10.42.1.11 10.42.1.12 10.42.1.13 10.42.1.21 10.42.1.22; do ssh_host "$ip" sudo tidectl start >/dev/null & done; wait
    ssh_host "$GATEWAY_IP" sudo tidectl start "POLICY=$policy" "SEED=$seed" >/dev/null
  fi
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
  else ssh_host "$(sched_addr "$1" | cut -d: -f1)" sudo tidectl kill >/dev/null; fi
}

kill_agent() {  # kill_agent NODE_ID
  if [ "$TARGET" = local ]; then docker compose kill -s KILL "$(agent_host "$1")" >/dev/null
  else ssh_host "$(agent_host "$1")" sudo tidectl kill >/dev/null; fi
}

# fault KIND -> prints the kill time (unix ms, this host's clock)
fault() {
  local kind=$1 target
  if [ "$kind" = leader ]; then target=$(leader_id); else target=node-a; fi
  if [ -x scripts/fault.sh ]; then
    scripts/fault.sh "$kind" "$target" | tail -n 1
    return
  fi
  local t; t=$(now_ms)
  if [ "$kind" = leader ]; then kill_scheduler "$target"; else kill_agent "$target"; fi
  log "fault: killed $kind $target at $t"
  echo "$t"
}

replay() {  # replay ARGS...
  local extra=()
  [ "$LIMIT" -gt 0 ] && extra=(-limit "$LIMIT")
  if [ "$TARGET" = local ]; then
    docker compose --profile bench run --rm -T bench replay -config "$CONFIG" ${extra[@]+"${extra[@]}"} "$@"
  else
    docker run --rm --network host -v /opt/tide/results:/opt/tide/results "$TIDE_IMAGE" \
      replay -config "$CONFIG" ${extra[@]+"${extra[@]}"} "$@"
  fi
}

# ---------- one run ----------

one() {  # one EXPERIMENT POLICY REPLICAS RATE_NAME RATE REP [FAULT]
  local exp=$1 policy=$2 replicas=$3 rate_name=$4 rate=$5 rep=$6 fault_kind=${7:-none}
  local seed=$((42 + rep))
  local run="${exp}-${policy}-r${replicas}-${rate_name}-${fault_kind}-rep${rep}"
  local out="$RESULTS/$run.csv"
  if [ -f "$out" ]; then log "skip $run (exists)"; return; fi

  cluster_fresh "$policy" "$seed"
  local leader; leader=$(wait_leader)
  set_desired "$leader" "$replicas"
  wait_ready "$leader" "$replicas"
  sleep 1.5   # > catalog_refresh_ms, so the gateway routes to every replica
  log "run $run (leader $leader, rate $rate)"

  local fault_file="$RESULTS/.$run.fault"
  rm -f "$fault_file"
  if [ "$fault_kind" != none ]; then
    ( sleep "$FAULT_AT_S"; fault "$fault_kind" > "$fault_file" ) &
  fi

  replay -rate "$rate" -out "$out" -run-id "$run" \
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
}

# ---------- experiments ----------

pilot() {
  for r in 0.0625 0.125 0.25; do
    one pilot random 2 "$r" "$r" 0
  done
  python3 analysis/summarize.py "$RESULTS" --out "$RESULTS/summary" | grep -E '^\| (pilot|experiment)' || true
}

e1() {
  for rep in $(seq 0 $((REPS - 1))); do
    for policy in random least_inflight; do
      one e1 "$policy" 2 1x "$PILOT_RATE" "$rep"
    done
  done
}

e2() {
  for rep in $(seq 0 $((REPS - 1))); do
    for mult in 2 8; do
      for n in 2 4; do
        one e2 least_inflight "$n" "${mult}x" "$(mul "$PILOT_RATE" "$mult")" "$rep"
      done
    done
  done
}

e3() {
  for rep in $(seq 0 $((REPS - 1))); do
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
  *) sed -n '2,25p' "$0"; exit 2 ;;
esac
log "done; results in $RESULTS (summarize: python3 analysis/summarize.py $RESULTS)"
