#!/usr/bin/env bash
# One-time server preparation: the deploy directory, a random database
# password and the public address. Safe to run again: it never overwrites
# .env.prod, and changes SITE_ADDRESS only when a new one is given.
#
#   scripts/prod-init.sh <site address>     e.g. 89.110.116.33.sslip.io
set -euo pipefail

host=${DEPLOY_HOST:-alert-engine}
dir=${DEPLOY_DIR:-/opt/alert-engine}
site=${1:?usage: prod-init.sh <site address>}

ssh "$host" bash -s -- "$dir" "$site" <<'REMOTE'
set -euo pipefail
dir=$1 site=$2
mkdir -p "$dir" && cd "$dir"
umask 077
random() { head -c 24 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
if [[ ! -f .env.prod ]]; then
  printf 'POSTGRES_USER=alerts\nPOSTGRES_PASSWORD=%s\nPOSTGRES_DB=alerts\n' "$(random)" > .env.prod
  echo "created $dir/.env.prod with a random database password"
else
  echo "kept $dir/.env.prod"
fi
# The bulk rules API and loadgen authenticate with it (SPEC §11).
if ! grep -q '^ADMIN_TOKEN=' .env.prod; then
  echo "ADMIN_TOKEN=$(random)" >> .env.prod
  echo "added a random ADMIN_TOKEN; read it with: ssh <host> grep ADMIN_TOKEN $dir/.env.prod"
fi
{ grep -v '^SITE_ADDRESS=' .env 2>/dev/null || true; echo "SITE_ADDRESS=$site"; } > .env.next && mv .env.next .env
echo "SITE_ADDRESS=$site"
REMOTE
