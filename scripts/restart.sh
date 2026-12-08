#!/usr/bin/env bash
# restart.sh: see fault.sh. Usage: scripts/restart.sh <s1|s2|s3|node-a|node-b> [--target local|aws] [--events FILE]
exec "$(dirname "$0")/fault.sh" restart "$@"
