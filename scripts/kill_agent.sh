#!/usr/bin/env bash
# kill_agent.sh: see fault.sh. Usage: scripts/kill_agent.sh <node-id> [--target local|aws] [--events FILE]
exec "$(dirname "$0")/fault.sh" agent "$@"
