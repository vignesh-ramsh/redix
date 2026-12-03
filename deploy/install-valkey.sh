#!/usr/bin/env bash
# Install Valkey, ARC's default Redix backend, as a systemd service from the project's own binary release.
#
#   sudo ./install-valkey.sh [--version 9.2.1] [--replace-redis] [--no-start]
#
# It downloads the release tarball from download.valkey.io, checks its SHA-256 (published next to it), installs it
# under /opt/valkey/<version>, links the programs into /usr/local/bin, creates a `valkey` user, installs
# valkey.conf and valkey.service (an existing /etc/valkey/valkey.conf is kept), and starts the service.
#
# Port 6379 can only have one server. If a Redis already runs there the script stops before changing anything,
# unless --replace-redis is given: then redis-server is stopped and disabled (its package is left installed, so
# going back is `systemctl disable --now valkey && systemctl enable --now redis-server`). Data in the old Redis is
# not copied: ARC keeps only caches and counters there, which refill by themselves.
#
# Pick the version from https://valkey.io/download/ (the latest patch of the newest line is the default below).
# Binaries are published for Ubuntu 22.04 (jammy) and 24.04 (noble), x86_64 and arm64.
set -euo pipefail

VERSION="9.2.1"
REPLACE_REDIS=0
START=1
while [ $# -gt 0 ]; do
  case "$1" in
    --version) VERSION="${2:?--version needs a value}"; shift 2 ;;
    --replace-redis) REPLACE_REDIS=1; shift ;;
    --no-start) START=0; shift ;;
    -h|--help) sed -n '2,15p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo $0)" >&2; exit 1; }
HERE="$(cd "$(dirname "$0")" && pwd)"

# read, don't source: os-release has its own VERSION, which would replace ours
CODENAME="$(sed -n 's/^VERSION_CODENAME=//p' /etc/os-release | tr -d '"')"
case "$(uname -m)" in x86_64) ARCH=x86_64 ;; aarch64|arm64) ARCH=arm64 ;; *) echo "no Valkey binary for $(uname -m)" >&2; exit 1 ;; esac
case "$CODENAME" in jammy|noble) ;; *) echo "no Valkey binary for '$CODENAME' (jammy and noble only): build from source instead" >&2; exit 1 ;; esac
NAME="valkey-${VERSION}-${CODENAME}-${ARCH}"
BASE="https://download.valkey.io/releases"

# Refuse before changing anything if something else holds the port.
if ss -ltn 2>/dev/null | grep -qE '[:.]6379\s' && ! systemctl is-active --quiet valkey; then
  if systemctl is-active --quiet redis-server && [ "$REPLACE_REDIS" -eq 1 ]; then
    :
  else
    echo "port 6379 is already in use (is it a Redis? then add --replace-redis)." >&2
    exit 1
  fi
fi

WORK="$(mktemp -d)"; trap 'rm -rf "$WORK"' EXIT
echo "downloading $NAME"
curl -fsSL -o "$WORK/$NAME.tar.gz" "$BASE/$NAME.tar.gz"
curl -fsSL -o "$WORK/$NAME.tar.gz.sha256" "$BASE/$NAME.tar.gz.sha256"
( cd "$WORK" && sha256sum -c "$NAME.tar.gz.sha256" )

install -d -m 0755 /opt/valkey
rm -rf "/opt/valkey/$VERSION"
tar -xzf "$WORK/$NAME.tar.gz" -C /opt/valkey
mv "/opt/valkey/$NAME" "/opt/valkey/$VERSION"
ln -sfn "/opt/valkey/$VERSION" /opt/valkey/current
for program in valkey-server valkey-cli valkey-check-aof valkey-check-rdb valkey-benchmark; do
  ln -sfn "/opt/valkey/current/bin/$program" "/usr/local/bin/$program"
done

id valkey >/dev/null 2>&1 || useradd --system --no-create-home --home-dir /var/lib/valkey --shell /usr/sbin/nologin valkey
install -d -m 0750 -o valkey -g valkey /var/lib/valkey
install -d -m 0755 /etc/valkey
[ -e /etc/valkey/valkey.conf ] || install -m 0640 -o root -g valkey "$HERE/valkey.conf" /etc/valkey/valkey.conf
install -m 0644 "$HERE/valkey.service" /etc/systemd/system/valkey.service
systemctl daemon-reload

if [ "$START" -eq 1 ]; then
  if [ "$REPLACE_REDIS" -eq 1 ] && systemctl is-enabled --quiet redis-server 2>/dev/null; then
    systemctl disable --now redis-server
  elif [ "$REPLACE_REDIS" -eq 1 ]; then
    systemctl stop redis-server 2>/dev/null || true
  fi
  systemctl enable --now valkey
  for _ in $(seq 1 20); do valkey-cli -h 127.0.0.1 ping 2>/dev/null | grep -q PONG && break; sleep 0.5; done
  valkey-cli -h 127.0.0.1 INFO server | grep -E 'valkey_version|server_name'
else
  echo "installed, not started (--no-start). Start it with: systemctl enable --now valkey"
fi
