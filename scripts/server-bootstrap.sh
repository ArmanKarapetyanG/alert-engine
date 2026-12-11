#!/usr/bin/env bash
# Prepares a fresh Ubuntu server for the production stack: Docker Engine and the
# Compose plugin from Docker's repository, Docker log rotation, firewall, time
# sync, the application directory. Idempotent: a second run changes nothing.
#
# Runs on the server as root, fed over SSH:
#
#   ssh root@<ip> 'bash -s' < scripts/server-bootstrap.sh
#
# Then, from the laptop:
#   1. point HostName of the alert-engine alias in ~/.ssh/config at <ip>
#      (and ssh-copy-id -i ~/.ssh/alert_engine root@<ip> if the key is not there);
#   2. task prod:init SITE=<ip>.sslip.io   (new POSTGRES_PASSWORD and ADMIN_TOKEN);
#   3. put TD_API_KEY into /opt/alert-engine/.env.prod (from a file, via stdin);
#   4. task deploy.
#
# Ports published by Docker bypass ufw; the firewall rules below cover the host.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive

if [ "$(id -u)" -ne 0 ]; then
  echo "run as root" >&2
  exit 1
fi
. /etc/os-release
if [ "${ID:-}" != ubuntu ]; then
  echo "Ubuntu expected, found ${ID:-unknown}" >&2
  exit 1
fi
codename=${UBUNTU_CODENAME:-$VERSION_CODENAME}

step() { printf '\n== %s\n' "$*"; }

step "base packages"
apt-get update -q
apt-get install -y -q ca-certificates curl ufw chrony

step "Docker repository ($codename)"
install -m 0755 -d /etc/apt/keyrings
if [ ! -s /etc/apt/keyrings/docker.asc ]; then
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
fi
repo="deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu $codename stable"
if [ "$(cat /etc/apt/sources.list.d/docker.list 2>/dev/null)" != "$repo" ]; then
  printf '%s\n' "$repo" >/etc/apt/sources.list.d/docker.list
  apt-get update -q
fi

step "Docker Engine"
apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin
# Compose may already come from Ubuntu's docker-compose-v2 package; the two
# packages conflict, so install the plugin only when compose is missing.
if ! docker compose version >/dev/null 2>&1; then
  apt-get install -y -q docker-compose-plugin
fi

step "Docker log rotation"
daemon='{
  "log-driver": "json-file",
  "log-opts": {"max-size": "10m", "max-file": "3"}
}'
install -m 0755 -d /etc/docker
if [ "$(cat /etc/docker/daemon.json 2>/dev/null)" != "$daemon" ]; then
  printf '%s\n' "$daemon" >/etc/docker/daemon.json
  systemctl restart docker
fi
systemctl enable --now docker containerd >/dev/null

step "firewall: 22, 80, 443"
ufw default deny incoming >/dev/null
ufw default allow outgoing >/dev/null
for rule in 22/tcp 80/tcp 443/tcp 443/udp; do
  ufw allow "$rule" >/dev/null
done
ufw --force enable >/dev/null

step "time sync"
systemctl enable --now chrony >/dev/null 2>&1 || systemctl enable --now chronyd >/dev/null

step "application directory"
install -m 0755 -d /opt/alert-engine

step "result"
printf 'os:      %s\n' "$PRETTY_NAME"
printf 'docker:  %s\n' "$(docker version --format '{{.Server.Version}}')"
printf 'compose: %s\n' "$(docker compose version --short)"
printf 'logs:    %s\n' "$(docker info --format '{{.LoggingDriver}}')"
printf 'ntp:     %s\n' "$(timedatectl show -p NTPSynchronized --value 2>/dev/null || echo unknown)"
printf 'disk:    %s free on /\n' "$(df -h --output=avail / | tail -1 | tr -d ' ')"
ufw status | sed -n '1p;/^--/,$p'
