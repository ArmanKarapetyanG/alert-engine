#!/usr/bin/env bash
# Builds an amd64 image, ships it over SSH without a registry, restarts the
# service and waits until the public URL reports the new version (SPEC §15.3).
#
#   scripts/deploy.sh            build and deploy the working tree
#   scripts/deploy.sh <tag>      roll back to an image already on the server
set -euo pipefail
cd "$(dirname "$0")/.."

host=${DEPLOY_HOST:-alert-engine}
dir=${DEPLOY_DIR:-/opt/alert-engine}
rollback=${1:-}

if [[ -n $rollback ]]; then
  # The tag reaches a remote shell command: only a plain image tag may pass.
  [[ $rollback =~ ^[A-Za-z0-9._-]+$ ]] ||
    { echo "invalid tag: use letters, digits, '.', '_' and '-'" >&2; exit 1; }
  tag=$rollback
  ssh "$host" "docker image inspect alert-engine:$tag >/dev/null" ||
    { echo "image alert-engine:$tag is not on $host" >&2; exit 1; }
else
  tag=$(git rev-parse --short=10 HEAD 2>/dev/null || echo nogit)
  if [[ -n $(git status --porcelain 2>/dev/null) ]]; then
    tag="$tag-dirty$(date -u +%H%M%S)"
  fi
  echo "==> build alert-engine:$tag (linux/amd64)"
  docker buildx build --platform linux/amd64 -f build/Dockerfile \
    --build-arg VERSION="$tag" -t "alert-engine:$tag" --load .
  echo "==> ship image to $host"
  docker save "alert-engine:$tag" | gzip -1 | ssh "$host" 'gunzip | docker load' >/dev/null
fi

echo "==> configuration"
scp -q deployments/compose.prod.yaml deployments/Caddyfile "$host:$dir/"

echo "==> start alert-engine:$tag"
ssh "$host" bash -s -- "$dir" "$tag" <<'REMOTE'
set -euo pipefail
dir=$1 tag=$2
cd "$dir"
[[ -f .env.prod ]] || { echo ".env.prod is missing: run task prod:init" >&2; exit 1; }
# Keep everything in .env except TAG, so a restart or a reboot uses this image.
{ grep -v '^TAG=' .env 2>/dev/null || true; echo "TAG=$tag"; } > .env.next && mv .env.next .env
docker compose -f compose.prod.yaml up -d --remove-orphans --wait --wait-timeout 90
site=$(sed -n 's/^SITE_ADDRESS=//p' .env)
for _ in $(seq 1 60); do
  if curl -fsS --max-time 3 "https://$site/api/health" 2>/dev/null | grep -q "\"version\":\"$tag\""; then
    echo "live: https://$site  version $tag"
    exit 0
  fi
  sleep 1
done
echo "https://$site/api/health does not report version $tag" >&2
docker compose -f compose.prod.yaml ps >&2
docker compose -f compose.prod.yaml logs --tail 30 caddy alertd >&2
exit 1
REMOTE
