#!/usr/bin/env bash
# kill_leader.sh: see fault.sh. Usage: scripts/kill_leader.sh [scheduler-id] [--target local|aws] [--events FILE]
exec "$(dirname "$0")/fault.sh" leader "$@"
