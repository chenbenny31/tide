#!/usr/bin/env bash
# Build the tide image for x86_64 (t3.small), push it to ECR as :<git sha> and
# :latest, and optionally have every host pull it.
#
#   deploy/aws/push_image.sh             # build + push
#   deploy/aws/push_image.sh --pull      # also `tidectl pull` on every host (via the bench host)
set -euo pipefail
cd "$(dirname "$0")/../.."

TF=deploy/aws/terraform
REPO=$(terraform -chdir=$TF output -raw ecr_repository)
REGION=$(echo "$REPO" | cut -d. -f4)
SHA=$(git rev-parse --short HEAD)$(git diff --quiet || echo -dirty)

aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "${REPO%%/*}"
docker buildx build --platform linux/amd64 -t "$REPO:$SHA" -t "$REPO:latest" --push .
echo "pushed $REPO:$SHA and :latest"

if [ "${1:-}" = "--pull" ]; then
  BENCH=$(terraform -chdir=$TF output -json public_ips | python3 -c 'import json,sys; print(json.load(sys.stdin)["bench"])')
  for ip in 10.42.1.11 10.42.1.12 10.42.1.13 10.42.1.21 10.42.1.22 10.42.1.30 10.42.1.40; do
    ssh -A -o StrictHostKeyChecking=accept-new "ec2-user@$BENCH" \
      "ssh -o StrictHostKeyChecking=accept-new ec2-user@$ip sudo tidectl pull" &
  done
  wait
  echo "all hosts pulled"
fi
