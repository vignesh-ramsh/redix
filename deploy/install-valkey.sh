#!/usr/bin/env bash
# Install Valkey, ARC's default Redix backend.
#
#   Linux (Ubuntu 22.04 / 24.04), as root:
#     sudo ./install-valkey.sh [--version 9.2.1] [--replace-redis] [--no-start]
#   macOS, as your normal user (needs Homebrew):
#     ./install-valkey.sh [--replace-redis] [--no-start]
#
# LINUX: downloads the release tarball from download.valkey.io, checks its SHA-256 (published next to it), installs
# it under /opt/valkey/<version>, links the programs into /usr/local/bin, creates a `valkey` user, installs
# valkey.conf and valkey.service (an existing /etc/valkey/valkey.conf is kept), and starts the service.
#
# MACOS: `brew install valkey`, ARC's settings in $(brew --prefix)/etc/valkey-arc.conf (included from brew's own
# valkey.conf), and `brew services restart valkey`, which runs it as a LaunchAgent: it starts at login. --version
# is ignored: Homebrew installs its current formula.
#
# Port 6379 can only have one server. If a Redis already runs there the script stops before changing anything,
# unless --replace-redis is given. Linux: redis-server is stopped and disabled (its package is left installed, so
# going back is `systemctl disable --now valkey && systemctl enable --now redis-server`). macOS: `brew services stop
# redis` and `brew unlink redis` (Homebrew will not link both: they install the same redis-* commands; going back is
# `brew services stop valkey && brew unlink valkey && brew link redis && brew services start redis`). Data in the old
# Redis is not copied: ARC keeps only caches and counters there, which refill by themselves.
#
# Pick the version from https://valkey.io/download/ (the latest patch of the newest line is the default below).
# Linux binaries are published for Ubuntu 22.04 (jammy) and 24.04 (noble), x86_64 and arm64.
set -euo pipefail

VERSION="9.2.1"
REPLACE_REDIS=0
START=1
while [ $# -gt 0 ]; do
  case "$1" in
    --version) VERSION="${2:?--version needs a value}"; shift 2 ;;
    --replace-redis) REPLACE_REDIS=1; shift ;;
    --no-start) START=0; shift ;;
    -h|--help) sed -n '2,24p' "$0"; exit 0 ;;
    *) echo "unknown option: $1" >&2; exit 2 ;;
  esac
done

HERE="$(cd "$(dirname "$0")" && pwd)"

# ---------------------------------------------------------------------------
# macOS: Homebrew's valkey, run by `brew services` (a launchd LaunchAgent, so it starts at login). No root:
# Homebrew refuses to run as root. --version is ignored (brew installs its current formula), and the
# ARC settings go into a separate file that valkey.conf includes, so brew upgrades never overwrite them.
# ---------------------------------------------------------------------------
if [ "$(uname -s)" = "Darwin" ]; then
  [ "$(id -u)" -ne 0 ] || { echo "on macOS run this as your normal user, not root (Homebrew refuses root)" >&2; exit 1; }
  command -v brew >/dev/null 2>&1 || { echo "Homebrew not found: install it from https://brew.sh first" >&2; exit 1; }
  PREFIX="$(brew --prefix)"
  [ "$VERSION" = "9.2.1" ] || echo "note: --version is ignored on macOS; Homebrew installs its current valkey" >&2

  if ! brew list --formula valkey >/dev/null 2>&1; then
    # Refuse before changing anything if something else holds the port.
    if lsof -nP -iTCP:6379 -sTCP:LISTEN >/dev/null 2>&1 && [ "$REPLACE_REDIS" -ne 1 ]; then
      echo "port 6379 is already in use (is it a Redis? then add --replace-redis)." >&2
      exit 1
    fi
    # Homebrew's redis and valkey both install redis-* commands, so brew will not link valkey beside it.
    if [ "$REPLACE_REDIS" -eq 1 ] && brew list --formula redis >/dev/null 2>&1; then
      brew services stop redis || true
      brew unlink redis
    fi
    brew install valkey
  fi

  # ARC's settings (append-only file every second, never evict) in their own file, included once at the end of
  # brew's valkey.conf: a later directive wins, and `brew upgrade` leaves our file alone. Left out: the lines
  # that only make sense for the Linux service (systemd supervision, /var/lib/valkey, log to journal).
  ARC_CONF="$PREFIX/etc/valkey-arc.conf"
  grep -vE '^(supervised|dir|logfile|daemonize)[[:space:]]' "$HERE/valkey.conf" >"$ARC_CONF"
  grep -qF "include $ARC_CONF" "$PREFIX/etc/valkey.conf" || printf '\n# ARC\ninclude %s\n' "$ARC_CONF" >>"$PREFIX/etc/valkey.conf"

  if [ "$START" -eq 1 ]; then
    brew services restart valkey
    for _ in $(seq 1 20); do valkey-cli -h 127.0.0.1 ping 2>/dev/null | grep -q PONG && break; sleep 0.5; done
    valkey-cli -h 127.0.0.1 INFO server | grep -E 'valkey_version|server_name'
  else
    echo "installed, not started (--no-start). Start it with: brew services start valkey"
  fi
  exit 0
fi

[ "$(id -u)" -eq 0 ] || { echo "run as root (sudo $0)" >&2; exit 1; }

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
