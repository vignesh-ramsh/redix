# Valkey for ARC (the default Redix backend)

ARC's `redix` plugin talks to a Valkey server (a Redis server works too: the protocol and every command ARC uses are
the same). Valkey is the default because it is BSD-licensed and maintained under the Linux Foundation.

## Versions

| | Version |
|---|---|
| **Recommended** | the latest patch of **9.2** (9.2.1 when this was written). 9.2 has the longest security support, to 2031-11. |
| **Minimum supported** | **7.2.16**. Nothing ARC uses needs a newer feature, and some managed services lag behind. |
| Redis | works, but 6.0 and older are past their support: use a maintained release. |

Always run the latest patch of your line. Valkey publishes its security fixes as patch releases, and ARC's rate
limiter runs Lua inside the server. Support dates: <https://valkey.io/topics/releases/>.

## Install on macOS (Homebrew)

```bash
plugins/redix/deploy/install-valkey.sh                  # a Mac with no Redis; run as yourself, not with sudo
plugins/redix/deploy/install-valkey.sh --replace-redis  # stop and unlink Homebrew's redis first
```

The script runs `brew install valkey`, writes ARC's settings (the ones listed below, minus the Linux-only service
lines) to `$(brew --prefix)/etc/valkey-arc.conf`, adds one `include` of it at the end of brew's `valkey.conf`, and
runs `brew services restart valkey`. That is a LaunchAgent, so Valkey starts when you log in. Data and logs are
under `$(brew --prefix)/var`. `--version` is ignored: Homebrew installs its current formula, so check it is still
9.x with `valkey-server --version`.

Homebrew will not link `redis` and `valkey` together (both install `redis-*` commands), hence `--replace-redis`.
Everything else on this page (`redix_url`, the password, what to expect) is the same as on Linux. To set a
password, edit `$(brew --prefix)/etc/valkey.conf` (`requirepass ...`), then `brew services restart valkey`.

## Install on Linux (Ubuntu 22.04 / 24.04, x86_64 or arm64)

```bash
sudo plugins/redix/deploy/install-valkey.sh                  # a machine with no Redis
sudo plugins/redix/deploy/install-valkey.sh --replace-redis  # stop and disable an existing redis-server first
sudo plugins/redix/deploy/install-valkey.sh --version 9.2.2  # another release
```

The script downloads the project's own binary release, **checks its SHA-256**, installs it under
`/opt/valkey/<version>`, links `valkey-server` and `valkey-cli` into `/usr/local/bin`, creates a `valkey` user,
installs `valkey.conf` to `/etc/valkey/` (an existing file is never overwritten) and `valkey.service`, and starts
the service. It stops before changing anything if something else already holds port 6379.

To upgrade, run it again with the new `--version`, then `sudo systemctl restart valkey`.

Point ARC at it (the default `redis://localhost:6379/0` is what a fresh install uses):

```bash
arc settings set redix_url redis://localhost:6379/0 --secret
arc redix status        # redix: OK ... server: valkey 9.2.1
```

## What the configuration chooses, and why

- **Loopback only** (`bind 127.0.0.1 -::1`, protected mode on). Other hosts need `bind` changed **and** a password.
- **Append-only file every second** (`appendonly yes`, `appendfsync everysec`) plus snapshots. A crash or power loss
  forgets at most about a second, which matters for one-time download links (their first use is recorded here). A
  `kill -9` was tested: keys and their expiry came back.
- **`maxmemory-policy noeviction`**: a key is never dropped silently. If memory runs out writes fail and ARC falls
  back (sessions to the database, the request limit to in-process counters, one-time links refused). Set `maxmemory`
  to bound the server.
- **The unit** may only write `/var/lib/valkey` (mode 0750, files 0600), sees no home folders, and restarts itself
  two seconds after a crash.

## A password

A fresh Valkey has none, which is the same protection as before: only this machine can connect. Valkey refuses an
`AUTH` with a password when none is configured (Redis 6 quietly accepted any), so a `redix_url` that carries a
password needs the server to have the same one:

```bash
# /etc/valkey/valkey.conf          requirepass <the password>
# then:                            sudo systemctl restart valkey      (macOS: brew services restart valkey)
arc settings set redix_url 'redis://:<the password>@localhost:6379/0' --secret
```

The integration tests connect to `redis://localhost:6379/1` without a password, so run them against a Valkey that has
none.

## Going back to Redis

Linux: `sudo systemctl disable --now valkey && sudo systemctl enable --now redis-server`. macOS:
`brew services stop valkey && brew unlink valkey && brew link redis && brew services start redis`. The Redis package
is left installed by `--replace-redis`. Nothing in ARC's Redis data needs copying: it holds caches, counters and one-time
link records, which refill by themselves.

## Things you will see

- **`errorstat_ERR` in `INFO errorstats`**: every new connection from redis-py 8 sends `CLIENT MAINT_NOTIFICATIONS`
  (a Redis Enterprise feature). Valkey answers "unknown subcommand" and redis-py carries on. One harmless error per
  connection: do not alert on it.
- **Without Redis or Valkey** ARC keeps working, with the fallbacks above. One-time download links are the one
  feature that refuses (503 `one_time_unavailable`), because their use can't be recorded.
