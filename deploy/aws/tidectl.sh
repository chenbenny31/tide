#!/usr/bin/env bash
# tidectl: run this host's TIDE container. Installed to /opt/tide/tidectl.sh on
# every EC2 instance by user data; the bench host calls it over SSH.
#
#   tidectl.sh start [KEY=VALUE ...]   pull the image if needed and start the role container
#   tidectl.sh stop                    graceful stop (SIGTERM, 5 s)
#   tidectl.sh kill                    SIGKILL, the crash used by E3 fault scripts
#   tidectl.sh restart [KEY=VALUE ...] stop + start
#   tidectl.sh wipe                    delete Raft data (fresh cluster); container must be stopped
#   tidectl.sh status                  print running|stopped
#   tidectl.sh pull                    pull $TIDE_IMAGE
#
# KEY=VALUE overrides apply to this start only; the gateway reads POLICY and SEED.
# Role settings come from /etc/tide/role.env (written by Terraform user data):
#   TIDE_ROLE=scheduler|agent|gateway|bench  TIDE_ID=s1|node-a|gateway|bench
#   TIDE_IMAGE=<ecr uri>:<tag>  AWS_REGION=...  TIDE_LOG_GROUP=/tide
set -euo pipefail

source /etc/tide/role.env
NAME=tide
CONFIG=config/tide.aws.yaml
POLICY=${POLICY:-least_inflight}
SEED=${SEED:-42}

login() {
  aws ecr get-login-password --region "$AWS_REGION" \
    | docker login --username AWS --password-stdin "${TIDE_IMAGE%%/*}" >/dev/null
}

role_args() {
  # SPEC-GAP(§4): flag names are assumed; keep in sync with compose.yaml.
  case "$TIDE_ROLE" in
    scheduler) echo scheduler -config "$CONFIG" -id "$TIDE_ID" ;;
    agent)     echo agent -config "$CONFIG" -node "$TIDE_ID" ;;
    gateway)   echo gateway -config "$CONFIG" -policy "$POLICY" -seed "$SEED" ;;
    *) echo "role $TIDE_ROLE has no long-running container" >&2; exit 2 ;;
  esac
}

running() { [ "$(docker inspect -f '{{.State.Running}}' "$NAME" 2>/dev/null || echo false)" = true ]; }

start() {
  for kv in "$@"; do export "${kv?}"; done
  POLICY=${POLICY:-least_inflight}; SEED=${SEED:-42}
  local args
  args=$(role_args)   # fails the script on an unknown role
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  docker image inspect "$TIDE_IMAGE" >/dev/null 2>&1 || { login; docker pull -q "$TIDE_IMAGE"; }
  # shellcheck disable=SC2086
  docker run -d --name "$NAME" --network host --init \
    -v /data/raft:/data/raft \
    --log-driver awslogs \
    --log-opt awslogs-region="$AWS_REGION" \
    --log-opt awslogs-group="$TIDE_LOG_GROUP" \
    --log-opt awslogs-stream="$TIDE_ID" \
    --log-opt mode=non-blocking \
    "$TIDE_IMAGE" $args >/dev/null
  echo "started $TIDE_ROLE $TIDE_ID $(date +%s%3N)"
}

case "${1:-}" in
  start)   shift; start "$@" ;;
  stop)    docker stop -t 5 "$NAME" >/dev/null 2>&1 || true; echo "stopped $(date +%s%3N)" ;;
  kill)    docker kill -s KILL "$NAME" >/dev/null; echo "killed $TIDE_ID $(date +%s%3N)" ;;
  restart) shift; docker stop -t 5 "$NAME" >/dev/null 2>&1 || true; start "$@" ;;
  wipe)    if running; then echo "stop first" >&2; exit 1; fi; rm -rf /data/raft/*; echo wiped ;;
  status)  if running; then echo running; else echo stopped; fi ;;
  pull)    login; docker pull -q "$TIDE_IMAGE" ;;
  *) sed -n '2,20p' "$0"; exit 2 ;;
esac
