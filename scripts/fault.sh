#!/usr/bin/env bash
# fault.sh: E3 fault injection (WS2, §12). SIGKILLs one process, or restarts it.
#
#   scripts/fault.sh leader [s1|s2|s3]       kill the leader (found via /v1/state if no id is given)
#   scripts/fault.sh agent  <node-a|node-b>  kill an agent
#   scripts/fault.sh restart <s1|...|node-a> bring a killed process back after the run
#
# Options (anywhere on the line):
#   --target local|native|aws
#                        local:  docker compose kill -s SIGKILL <service>   (default: $TIDE_TARGET or local)
#                        native: scripts/native.sh kill <id> (plain processes, no Docker)
#                        aws:    ssh to the host, then docker kill tide
#   --events FILE        append {"event","kind","target","wall_ts"} to FILE (default: $TIDE_EVENTS, if set)
#
# The LAST line of stdout is the event time in unix ms on this host's clock.
# For a kill it is taken right AFTER the kill command returns, when the process
# is surely gone (docker compose / ssh take a few hundred ms to deliver the
# signal, and the old leader can still answer polls in that window).
# scripts/run_matrix.sh reads it as fault_unix_ms.
#
# kill_leader.sh, kill_agent.sh and restart.sh (§12) are short wrappers around this.
#
# SPEC-GAP(§12): the doc names deploy/hosts.env for the AWS host list; it does
# not exist yet, so the IPs below are the fixed ones from config/tide.aws.yaml.
set -euo pipefail
cd "$(dirname "$0")/.."

TARGET=${TIDE_TARGET:-local}
EVENTS=${TIDE_EVENTS:-}
args=()
while [ $# -gt 0 ]; do
  case "$1" in
    --target) TARGET=$2; shift 2 ;;
    --target=*) TARGET=${1#*=}; shift ;;
    --events) EVENTS=$2; shift 2 ;;
    --events=*) EVENTS=${1#*=}; shift ;;
    *) args+=("$1"); shift ;;
  esac
done
set -- ${args[@]+"${args[@]}"}
kind=${1:-}
who=${2:-}

usage() { sed -n '2,13p' "$0" >&2; exit 2; }
[ -n "$kind" ] || usage
case "$TARGET" in local|native|aws) ;; *) echo "--target must be local, native or aws" >&2; exit 2 ;; esac

# where each process runs: compose service (local) and host IP (aws)
service_of() { case $1 in s1|s2|s3) echo "$1" ;; node-a) echo agent-a ;; node-b) echo agent-b ;; *) return 1 ;; esac; }
ip_of() {
  case $1 in
    s1) echo 10.42.1.11 ;; s2) echo 10.42.1.12 ;; s3) echo 10.42.1.13 ;;
    node-a) echo 10.42.1.21 ;; node-b) echo 10.42.1.22 ;; *) return 1 ;;
  esac
}
http_of() {  # scheduler HTTP address as seen from where this script runs
  if [ "$TARGET" != aws ]; then
    case $1 in s1) echo localhost:8101 ;; s2) echo localhost:8102 ;; s3) echo localhost:8103 ;; esac
  else
    echo "$(ip_of "$1"):810${1#s}"
  fi
}

find_leader() {
  for id in s1 s2 s3; do
    if curl -sf -m 1 "http://$(http_of "$id")/v1/state" | python3 -c \
      'import json,sys; sys.exit(0 if json.load(sys.stdin)["raft"]["role"]=="leader" else 1)' 2>/dev/null; then
      echo "$id"; return
    fi
  done
  return 1
}

now_ms() { python3 -c 'import time; print(int(time.time()*1000))'; }
ssh_host() { ssh -o StrictHostKeyChecking=accept-new -o ConnectTimeout=5 "ec2-user@$1" "${@:2}"; }

record() {  # record EVENT KIND TARGET TIME
  [ -n "$EVENTS" ] || return 0
  mkdir -p "$(dirname "$EVENTS")"
  printf '{"event":"%s","kind":"%s","target":"%s","wall_ts":%s}\n' "$1" "$2" "$3" "$4" >> "$EVENTS"
}

case "$kind" in
  leader)
    if [ -z "$who" ]; then who=$(find_leader) || { echo "no scheduler reports role=leader" >&2; exit 1; }; fi
    case $who in s1|s2|s3) ;; *) echo "not a scheduler: $who" >&2; exit 2 ;; esac
    ;;
  agent)
    case $who in node-a|node-b) ;; *) echo "agent needs node-a or node-b" >&2; exit 2 ;; esac
    ;;
  restart)
    service_of "$who" >/dev/null || { echo "unknown process: $who" >&2; exit 2; }
    t=$(now_ms)
    if [ "$TARGET" = local ]; then docker compose start "$(service_of "$who")" >/dev/null
    elif [ "$TARGET" = native ]; then scripts/native.sh start "$who"
    else ssh_host "$(ip_of "$who")" sudo tidectl start >/dev/null; fi
    case $who in s*) k=leader ;; *) k=agent ;; esac
    record restart "$k" "$who" "$t"
    echo "restarted $who" >&2
    echo "$t"
    exit 0
    ;;
  *) usage ;;
esac

if [ "$TARGET" = local ]; then
  docker compose kill -s SIGKILL "$(service_of "$who")" >/dev/null
elif [ "$TARGET" = native ]; then
  scripts/native.sh kill "$who"
else
  ssh_host "$(ip_of "$who")" sudo docker kill -s KILL tide >/dev/null
fi
t=$(now_ms)  # after the kill returned, see the header
record kill "$kind" "$who" "$t"
echo "killed $kind $who" >&2
echo "$t"
