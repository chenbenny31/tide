#!/usr/bin/env bash
# Live demo of TIDE on one machine: leader election, placement, a streamed request,
# a leader kill and an agent kill under load, and scale-up after recovery.
#
#   scripts/demo.sh            run it on Docker (docker compose, the same cluster as run_matrix.sh)
#   scripts/demo.sh --native   run it without Docker: go build, then plain processes on localhost
#   scripts/demo.sh status     print the cluster status (either mode)
#   scripts/demo.sh down       stop the cluster (whichever mode started it)
#
# Press Enter between steps. DEMO_AUTO=1 runs straight through (for rehearsals and CI).
# Native mode runs the processes through scripts/native.sh (logs in .native/logs/).
# Both modes use ports 8101-8103 (schedulers), 8201-8202 (agents) and 8080 (gateway),
# so stop one mode before starting the other.
set -euo pipefail
cd "$(dirname "$0")/.."

MODE=docker
ACTION=run
for a in "$@"; do
  case "$a" in
    --native) MODE=native ;;
    --docker) MODE=docker ;;
    run|status|down) ACTION=$a ;;
    -h|--help) awk 'NR > 1 && /^set -euo/ { exit } NR > 1' "$0"; exit 0 ;;
    *) echo "unknown argument: $a" >&2; exit 2 ;;
  esac
done

DEMO=.native
TOOL="python3 scripts/demo_tool.py"
LOAD_CSV=results/demo/load.csv
BOLD=$'\033[1m'; DIM=$'\033[2m'; RESET=$'\033[0m'
[ -t 1 ] || { BOLD=; DIM=; RESET=; }

now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }

step() {  # step "title" "what to point out"
  echo
  echo "${BOLD}== $1${RESET}"
  [ -n "${2:-}" ] && echo "${DIM}$2${RESET}"
  if [ -z "${DEMO_AUTO:-}" ] && [ -t 0 ]; then read -r -p "   [Enter] " _; fi
}

leader_id() { $TOOL status | sed -n 's/.*\(s[123]\) leader.*/\1/p' | head -n 1; }

service_of() { case $1 in s1|s2|s3) echo "$1" ;; node-a) echo agent-a ;; node-b) echo agent-b ;; esac; }

# ---------- mode-independent controls ----------

ports_free() {
  local p
  for p in 8101 8102 8103 8201 8202 8080; do
    if curl -s -m 1 -o /dev/null "http://localhost:$p/healthz"; then
      echo "port $p is in use (a cluster from the other mode?). Run scripts/demo.sh down first." >&2
      return 1
    fi
  done
}

cluster_up() {
  if [ "$MODE" = docker ]; then
    docker compose down -v --remove-orphans >/dev/null 2>&1 || true
    ports_free
    TIDE_POLICY=least_inflight TIDE_SEED=42 docker compose up -d --build s1 s2 s3 agent-a agent-b gateway
  else
    scripts/native.sh down
    ports_free
    echo "building and starting s1 s2 s3 node-a node-b gateway (logs in $DEMO/logs/) ..."
    scripts/native.sh up least_inflight 42
  fi
}

cluster_down() {  # stops both modes, so `down` needs no flag
  scripts/native.sh down
  if command -v docker >/dev/null 2>&1 && [ -n "$(docker compose ps -q 2>/dev/null)" ]; then
    docker compose down -v --remove-orphans
  fi
  echo "cluster stopped"
}

kill_proc() {  # kill_proc ID
  if [ "$MODE" = docker ]; then docker compose kill -s SIGKILL "$(service_of "$1")" >/dev/null
  else scripts/native.sh kill "$1"; fi
}

start_proc() {  # start_proc ID: restarts a killed process with its old Raft data
  if [ "$MODE" = docker ]; then docker compose start "$(service_of "$1")" >/dev/null
  else scripts/native.sh start "$1"; fi
}

set_desired() {  # set_desired N
  local lid; lid=$(leader_id)
  local port=$((8100 + ${lid#s}))
  curl -sf -m 5 -X POST -H 'Content-Type: application/json' -d "{\"replicas\": $1}" \
    "http://localhost:$port/v1/desired"
  echo "  (POST /v1/desired on leader $lid)"
}

start_load() {  # start_load SECONDS: replay the first SECONDS of the trace at r = 0.125 in the background
  local n
  n=$(python3 -c "import csv,sys; print(sum(float(r['arrival_s'])/0.125 <= $1 for r in csv.DictReader(open('data/window.csv'))))")
  mkdir -p "$(dirname "$LOAD_CSV")"
  rm -f "$LOAD_CSV" "$LOAD_CSV.meta.json"
  if [ "$MODE" = docker ]; then
    docker compose --profile bench run --rm -T bench replay -config config/tide.local.yaml \
      -rate 0.125 -limit "$n" -warmup 0 -metrics-addr "" -out "$LOAD_CSV" -run-id demo > "$DEMO/load.log" 2>&1 &
  else
    scripts/native.sh run replay -config config/tide.local.yaml -rate 0.125 -limit "$n" -warmup 0 -metrics-addr "" \
      -out "$LOAD_CSV" -run-id demo > "$DEMO/load.log" 2>&1 &
  fi
  LOAD_PID=$!
  echo "  replaying $n trace requests over ${1} s in the background (0.65 requests/s, the E1 rate)"
}

# ---------- the demo ----------

demo() {
  mkdir -p "$DEMO"
  trap 'echo; echo "stopped; the cluster is still running (scripts/demo.sh down to stop it)"; exit 130' INT

  step "1. Start the cluster" \
    "Three schedulers run Raft, two node agents host simulated GPU replicas, one gateway routes requests ($MODE mode)."
  cluster_up
  $TOOL wait-leader
  $TOOL status

  step "2. Ask for 2 replicas" \
    "The leader commits desired=2 through Raft, then places one replica per node. Loading a model takes 2 s."
  set_desired 2
  $TOOL wait-ready 2
  $TOOL status

  step "3. One request through the gateway" \
    "The gateway picks a replica from the catalog and relays its token stream (SSE). Raft is not on this path."
  $TOOL stream --input 400 --output 120

  step "4. Background load" \
    "Real trace arrivals from Azure LLM Inference 2023. It keeps running through both failures below."
  start_load 90
  sleep 5

  step "5. Kill the Raft leader (SIGKILL)" \
    "The followers stop hearing heartbeats and elect a new leader in 1-2.5 s; the gateway refetches the catalog from it. Its cached catalog stays usable for 2 s, so a slow election shows up as a few 503s."
  local old t
  old=$(leader_id)
  t=$(now_ms)
  kill_proc "$old"
  echo "  killed $old"
  $TOOL leader-failover "$old" --since-ms "$t"
  $TOOL status

  step "6. Kill agent node-a (SIGKILL)" \
    "Its replica dies with it. The leader marks node-a lost 4-7 s after the kill and re-places the replica on node-b. Until the catalog drops it, least_inflight keeps sending requests to the dead replica (gap failures)."
  t=$(now_ms)
  kill_proc node-a
  echo "  killed node-a"
  $TOOL agent-failover node-a --since-ms "$t"
  $TOOL status

  step "7. Load results" "Every trace request is one CSV row: ok, rejected (429, replica full) or failed with a code."
  echo "  waiting for the replay to finish ..."
  wait "$LOAD_PID" || true
  $TOOL load-summary "$LOAD_CSV"

  step "8. Bring both back" \
    "$old rejoins as a follower and catches up from the leader's log; node-a heartbeats again and becomes alive."
  start_proc "$old"
  start_proc node-a
  sleep 4
  $TOOL status

  step "9. Scale to 4 replicas" "The two new replicas go to node-a's free slots."
  set_desired 4
  $TOOL wait-ready 4
  $TOOL status

  echo
  echo "${BOLD}Done.${RESET} The cluster is still running: try '$TOOL status', or stop it with 'scripts/demo.sh down'."
}

case "$ACTION" in
  run) demo ;;
  status) $TOOL status ;;
  down) cluster_down ;;
esac
