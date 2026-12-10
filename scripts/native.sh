#!/usr/bin/env bash
# native.sh: run the TIDE cluster as plain processes on this machine, without Docker.
# Same hostnames-to-ports layout as compose.yaml, so everything on localhost works the
# same: schedulers 8101-8103, agents 8201-8202, gateway 8080. Used by
# `TIDE_TARGET=native scripts/run_matrix.sh`, `scripts/fault.sh --target native` and
# `scripts/demo.sh --native`.
#
#   scripts/native.sh up [POLICY] [SEED]      build, wipe Raft data, start all six processes
#   scripts/native.sh down                    SIGKILL everything this script started
#   scripts/native.sh kill ID                 SIGKILL one process (s1..s3, node-a, node-b, gateway)
#   scripts/native.sh start ID                start one process again, keeping its Raft data
#   scripts/native.sh gateway POLICY SEED     restart only the gateway with a new policy and seed
#   scripts/native.sh run CMD ARGS...         run a bench binary (replay, checker); -config is
#                                             replaced with the native config
#
# Binaries, config, Raft data, pids and logs live in .native/ (logs: .native/logs/<id>.log).
set -euo pipefail
cd "$(dirname "$0")/.."

DIR=.native
BIN=$DIR/bin
CFG=$DIR/tide.yaml
IDS="s1 s2 s3 node-a node-b gateway"

build() {
  go build -o "$BIN/" ./cmd/scheduler ./cmd/agent ./cmd/gateway ./cmd/replay ./cmd/checker
}

config() {
  mkdir -p "$DIR/logs" "$DIR/pids" "$DIR/raft"
  # config/tide.local.yaml with the compose hostnames replaced by localhost
  sed -E -e 's/"(s1|s2|s3|agent-a|agent-b|gateway):/"127.0.0.1:/g' \
         -e "s|^(  data_dir: ).*|\\1\"$PWD/$DIR/raft\"|" \
         config/tide.local.yaml > "$CFG"
}

alive() { [ -f "$DIR/pids/$1.pid" ] && kill -0 "$(cat "$DIR/pids/$1.pid")" 2>/dev/null; }

start() {  # start ID [POLICY SEED]
  local id=$1 cmd
  if alive "$id"; then echo "$id is already running" >&2; return 0; fi
  case $id in
    s1|s2|s3) cmd=("$BIN/scheduler" -config "$CFG" -id "$id") ;;
    node-a|node-b) cmd=("$BIN/agent" -config "$CFG" -node "$id") ;;
    gateway)
      local policy=${2:-$(cat "$DIR/policy" 2>/dev/null || echo least_inflight)}
      local seed=${3:-$(cat "$DIR/seed" 2>/dev/null || echo 42)}
      echo "$policy" > "$DIR/policy"; echo "$seed" > "$DIR/seed"
      cmd=("$BIN/gateway" -config "$CFG" -policy "$policy" -seed "$seed") ;;
    *) echo "unknown process: $id" >&2; return 2 ;;
  esac
  # a script's background jobs ignore SIGINT, so Ctrl-C in the caller does not stop the cluster
  nohup "${cmd[@]}" >> "$DIR/logs/$id.log" 2>&1 < /dev/null &
  echo $! > "$DIR/pids/$id.pid"
}

kill_one() {
  local f="$DIR/pids/$1.pid"
  if [ -f "$f" ]; then
    local pid; pid=$(cat "$f")
    kill -9 "$pid" 2>/dev/null || true
    # wait until it has exited, so its ports are free. A killed process can linger as a
    # zombie until someone reaps it, and kill -0 still succeeds on a zombie, so ask ps.
    for _ in $(seq 1 50); do
      case "$(ps -o stat= -p "$pid" 2>/dev/null)" in ""|Z*) break ;; esac
      sleep 0.02
    done
    rm -f "$f"
  fi
}

case "${1:-}" in
  up)
    for id in $IDS; do kill_one "$id"; done
    build
    rm -rf "$DIR/raft" "$DIR/logs"
    config
    for id in s1 s2 s3 node-a node-b; do start "$id"; done
    start gateway "${2:-least_inflight}" "${3:-42}"
    ;;
  down) for id in $IDS; do kill_one "$id"; done ;;
  kill) kill_one "$2" ;;
  start) [ -f "$CFG" ] || config; start "$2" ;;
  gateway) kill_one gateway; start gateway "$2" "$3" ;;
  run)
    shift
    [ -x "$BIN/$1" ] || build
    [ -f "$CFG" ] || config
    cmd=("$BIN/$1"); shift
    while [ $# -gt 0 ]; do
      if [ "$1" = -config ]; then cmd+=(-config "$CFG"); shift 2; else cmd+=("$1"); shift; fi
    done
    exec "${cmd[@]}"
    ;;
  *) awk 'NR > 1 && /^set -euo/ { exit } NR > 1' "$0"; exit 2 ;;
esac
