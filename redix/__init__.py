"""
redix — ARC provider plugin: cache, distributed locks, pub/sub, and
rate-limit counters ("one dependency, four jobs" per the Architecture
tech-stack table).

Backend: any server speaking the Redis wire protocol (RESP2/RESP3) — a real
Redis, or Valkey (the BSD-licensed, wire-compatible fork). redix talks to
it entirely through `redis-py` (the `redis` package on PyPI), which is
just a RESP client and doesn't care which of the two is on the other end
of the socket; nothing in this file, or in `redix_url`'s value, picks one
over the other — point it at whichever server you're actually running.
Every mention of "Redis" below describing a general backend behavior
(timeouts, failover, instance topology) applies identically to Valkey; the
Lua/EVAL script further down calls the `redis.call(...)` Lua API
specifically because that's the literal function name both Redis' and
Valkey's own Lua interpreters expose — not a reference to which server
you're running.

Exports `arc.redix`. Nothing hard-requires it — not every ARC project wants
caching/locks/pubsub/rate-limiting, so it stays a plain standalone plugin
like any other, including for `authn` (Phase 4, docs/arc.MD §3.13): rate
limiting genuinely upgrades when redix is installed, but account lockout
is Postgres-backed and works identically without it — redix stays an
`optional_requires` there too, never a hard dependency. redix's own
manifest never changes based on what any other plugin decides.

Same lifecycle note as pgdb: register() only constructs the provider;
`await arc.redix.open()` / `await arc.redix.close()` are the application's
job at startup/shutdown until a real lifecycle hook design exists.
"""

from __future__ import annotations

import asyncio
import contextlib
import enum
import logging
import time
from collections.abc import Awaitable, Callable
from typing import Any, TypeVar

import arc
import redis.asyncio as redis
from redis.exceptions import ConnectionError as RedisConnectionError
from redis.exceptions import LockError, RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

T = TypeVar("T")

CAPABILITY = "redix"
URL_KEY = "redix_url"
SOCKET_TIMEOUT_MS_KEY = "redix_socket_timeout_ms"
MAX_CONNECTIONS_KEY = "redix_max_connections"
POOL_WAIT_MS_KEY = "redix_pool_wait_ms"

#: Connections one process may hold open to the server. redis-py's own default is 100 and, when all
#: are in use, its stock pool raises "Too many connections" at once - which a gateway worker with
#: ~100 requests in flight reached (each request makes one or more calls). Connections are opened
#: on demand, so a large ceiling costs nothing until a process is that busy; keep
#: (processes) x (this) under the server's `maxclients` (10000 by default).
DEFAULT_MAX_CONNECTIONS = 512
#: How long a call waits for a free connection when all are in use, before it fails like any other
#: Redis error (callers already degrade on that: the rate limiter to its in-process counter, the
#: session cache to the database). 0 = fail at once.
DEFAULT_POOL_WAIT_MS = 1_000
#: How long one call waits for the server. Redis answers in well under a millisecond on the same machine; this is the
#: time a request loses when the server is frozen, so it is short. A distant server may need more.
DEFAULT_SOCKET_TIMEOUT_MS = 500
#: While the server is not answering, how often one background check asks whether it is back.
PROBE_INTERVAL_SECONDS = 1.0
#: The limit of that check when `redix_socket_timeout_ms` is 0 (off): a check must never hang.
_PROBE_TIMEOUT_WHEN_OFF_SECONDS = 0.5

_logger = logging.getLogger("redix")


class _CountingPool(redis.BlockingConnectionPool):
    """redis-py's blocking pool (a caller waits for a free connection) that also counts the waits
    that ran out - the signal that the pool is too small for the load, as opposed to any other
    connection failure (a server that is down fails with a different error, no timeout behind it)."""

    wait_timeouts = 0
    #: set on the error of a wait that ran out: this process is busy, which says nothing about the server
    WAIT_RAN_OUT = "_redix_pool_wait_ran_out"

    async def get_connection(self, *args: Any, **kwargs: Any) -> Any:
        try:
            return await super().get_connection(*args, **kwargs)
        except RedisConnectionError as exc:
            if isinstance(exc.__cause__, asyncio.TimeoutError):
                self.wait_timeouts += 1
                setattr(exc, self.WAIT_RAN_OUT, True)
            raise


class RedixUnavailable(RedisConnectionError):
    """Raised at once, without asking the server, while it is known not to be answering. It is a redis
    ConnectionError, so a caller that falls back on one needs nothing new. Where nothing falls back, gateway
    answers 503 with Retry-After."""

    http_status = 503
    retry_after = 2
    http_detail = "The service is temporarily unavailable. Please try again in a moment."


class _Breaker:
    """Remembers that the server stopped answering, so that each call does not have to find out again by waiting.

    A call that fails because of the connection leads to one check on a new connection (shared by all calls failing at
    that moment). If the check is answered nothing changes: it was one slow reply, or a pooled connection that had
    died. If not, calls fail at once with RedixUnavailable and one background task repeats the check every second
    until the server answers. A healthy server is never polled. Each process decides for itself."""

    def __init__(self, probe: Callable[[], Awaitable[None]]) -> None:
        self._probe = probe
        self._checking: asyncio.Task | None = None
        self._watching: asyncio.Task | None = None
        self.down_since: float | None = None
        self.trips = 0

    @property
    def is_down(self) -> bool:
        return self.down_since is not None

    async def call(self, op: Callable[[], Awaitable[T]]) -> T:
        if self.is_down:
            raise RedixUnavailable("Redis is not answering; this call was not sent")
        try:
            return await op()
        except (RedisConnectionError, RedisTimeoutError, OSError, asyncio.TimeoutError) as exc:
            if not getattr(exc, _CountingPool.WAIT_RAN_OUT, False):
                await self._check(exc)
            raise

    async def _check(self, exc: BaseException) -> None:
        if self.is_down:
            return
        if self._checking is None or self._checking.done():
            self._checking = asyncio.create_task(self._trip_unless_answered(f"{type(exc).__name__}: {exc}"))
        # shield: a caller that gives up must not cancel the check the others are waiting for
        await asyncio.shield(self._checking)

    async def _answers(self) -> bool:
        try:
            await self._probe()
        except Exception:  # noqa: BLE001 - whatever the reason, it cannot be used now
            return False
        return True

    async def _trip_unless_answered(self, reason: str) -> None:
        if await self._answers():
            return
        self.down_since = time.monotonic()
        self.trips += 1
        _logger.error(
            "Redis is not answering (%s): working without it, and checking every %gs until it is back",
            reason, PROBE_INTERVAL_SECONDS,
        )
        self._watching = asyncio.create_task(self._watch())

    async def _watch(self) -> None:
        while True:
            await asyncio.sleep(PROBE_INTERVAL_SECONDS)
            if await self._answers():
                _logger.warning("Redis answers again after %.1fs: using it", time.monotonic() - (self.down_since or 0))
                self.down_since = None
                return

    async def close(self) -> None:
        for task in (self._checking, self._watching):
            if task is not None and not task.done():
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError, RuntimeError):
                    await task
        self._checking = self._watching = self.down_since = None


class RedixProvider:
    def __init__(
        self,
        url: str,
        socket_timeout_ms: int = DEFAULT_SOCKET_TIMEOUT_MS,
        max_connections: int = DEFAULT_MAX_CONNECTIONS,
        pool_wait_ms: int = DEFAULT_POOL_WAIT_MS,
    ) -> None:
        if max_connections < 1:
            raise ValueError(f"max_connections must be at least 1, got {max_connections}")
        if pool_wait_ms < 0:
            raise ValueError(f"pool_wait_ms cannot be negative, got {pool_wait_ms}")
        self.url = url
        self.max_connections = max_connections
        self.pool_wait_ms = pool_wait_ms
        self._pool: _CountingPool | None = None
        #: kept on the provider, not the pool, so close() + open() does not reset the count
        self._wait_timeouts_before_reopen = 0
        # 0 disables it (redis-py's own default: no timeout, wait
        # indefinitely). A real gap found by this project's own failure-
        # mode audit: redis.from_url() with no timeout means a server
        # (Redis or Valkey — the timeout is a socket-level setting, it
        # applies identically to either) that goes silently unresponsive
        # (not a clean connection-refused — a network partition, an
        # overloaded server that stops replying, a black-holed connection)
        # hangs a read/write for as long as the OS's own TCP-level timeout,
        # which on Linux is commonly measured in MINUTES — a request-
        # handling path that expects a cache lookup to cost single-digit
        # milliseconds, and that already catches Exception to degrade
        # gracefully to the DB (see authn's own _cache_get_session/
        # _cache_set_session), was never actually protected against THIS
        # failure mode: `except Exception` can't catch a call that hasn't
        # raised yet because it's still blocked.
        self.socket_timeout_ms = socket_timeout_ms
        self._client: redis.Redis | None = None
        self._breaker = _Breaker(self._probe)
        # Registered once in open(), below — see rate_limit()'s own
        # docstring for why (EVALSHA instead of sending the full Lua
        # source on every call, on the hottest path in the system).
        self._rate_limit_script: Any | None = None

    async def open(self) -> None:
        if self._client is None:
            timeout = self.socket_timeout_ms / 1000 if self.socket_timeout_ms > 0 else None
            self._pool = _CountingPool.from_url(
                self.url,
                max_connections=self.max_connections,
                timeout=self.pool_wait_ms / 1000,
                socket_timeout=timeout,
                socket_connect_timeout=timeout,
            )
            self._client = redis.Redis(connection_pool=self._pool)
            self._rate_limit_script = self._client.register_script(self._RATE_LIMIT_LUA)

    async def _probe(self) -> None:
        """PING on a connection of its own (the pooled ones may be stuck), within one time limit for all of it:
        connecting, signing in and the answer. Raises if there is none."""
        limit = self.socket_timeout_ms / 1000 if self.socket_timeout_ms > 0 else _PROBE_TIMEOUT_WHEN_OFF_SECONDS
        client = redis.Redis.from_url(self.url, socket_timeout=limit, socket_connect_timeout=limit)
        try:
            await asyncio.wait_for(client.ping(), timeout=limit)
        finally:
            with contextlib.suppress(Exception):
                await client.aclose()

    async def close(self) -> None:
        await self._breaker.close()
        if self._client is not None:
            self._wait_timeouts_before_reopen += self._pool.wait_timeouts if self._pool is not None else 0
            # the pool was built here, not by the client, so the client will not close it on its own
            await self._client.aclose(close_connection_pool=True)
            self._client = None
            self._pool = None
            self._rate_limit_script = None

    def metrics(self) -> dict[str, int]:
        """arc.metrics.collect()'s hook: this process's pool, for /metrics. `pool_wait_timeouts_total`
        above zero means calls ran out of patience waiting for a connection - raise
        redix_max_connections (or look for a call that holds one for long). `unavailable` is 1 while this process works
        without the server because it does not answer; `unavailable_total` counts how often that began."""
        pool = self._pool
        in_use = len(getattr(pool, "_in_use_connections", ())) if pool is not None else 0
        return {
            "pool_max_connections": self.max_connections,
            "pool_connections_in_use": in_use,
            "unavailable": int(self._breaker.is_down),
            "unavailable_total": self._breaker.trips,
            "pool_wait_timeouts_total": self._wait_timeouts_before_reopen + (pool.wait_timeouts if pool is not None else 0),
        }

    @property
    def is_open(self) -> bool:
        """Whether `open()` has been called (and `close()` has not): the client exists. Says nothing about whether the
        server answers; a call can still fail with a connection error."""
        return self._client is not None

    def _client_or_raise(self) -> redis.Redis:
        if self._client is None:
            raise RuntimeError(
                "redix client is not open — call `await arc.redix.open()` "
                "during your application's startup first."
            )
        return self._client

    # ---- cache -------------------------------------------------------- #
    async def get(self, key: str) -> Any:
        client = self._client_or_raise()
        return await self._breaker.call(lambda: client.get(key))

    async def set(self, key: str, value: Any, ex: int | None = None, nx: bool = False) -> bool:
        """Store `value` under `key`, for `ex` seconds if given. With `nx=True` it is stored only if the key does not
        exist yet, and the answer says whether it was: this is one atomic step on the server, so of several callers
        racing for the same key exactly one gets True (the "first to claim it" primitive). Without `nx` it always
        stores and returns True."""
        client = self._client_or_raise()
        return bool(await self._breaker.call(lambda: client.set(key, value, ex=ex, nx=nx)))

    async def delete(self, key: str) -> None:
        """Remove `key`. Always sent, even while the server is taken to be down: callers clear a cached session or
        role with this and rely on it either happening or raising, so it must not be skipped on a guess."""
        await self._client_or_raise().delete(key)

    # ---- distributed lock ---------------------------------------------- #
    def lock(
        self,
        name: str,
        timeout: float = 10.0,
        *,
        renew_interval: float | None = None,
        blocking_timeout: float | None = None,
    ):
        """`async with arc.redix.lock("job:123") as fencing_token:` — a
        distributed lock that renews itself in the background for as long
        as it's held (so a critical section that happens to run longer
        than `timeout` doesn't silently lose the lock out from under it —
        the single biggest footgun with a plain TTL-based lock), and hands
        back a fencing token: an integer that only ever goes up, once per
        successful acquire of THIS name, forever (Kleppmann's "How to do
        distributed locking" — the fencing-tokens pattern). Pass it to
        whatever you're protecting (a write to pgdb, a call to some other
        service) so that side can reject any write carrying a token lower
        than the highest one it has already seen — the one thing renewal
        can reduce the odds of but can never fully rule out (a long GC/
        scheduler pause between acquiring and your first write can still
        let the TTL lapse before the first renewal even runs).

        `blocking_timeout` bounds how long `__aenter__` will WAIT to
        acquire a lock someone else already holds — defaults to `timeout`
        itself (one lease-length is a reasonable bound: a healthy holder
        renews well within that, and a dead one's own lease will already
        have lapsed by then). redis-py's own default is
        `blocking_timeout=None` — wait forever — which turns one slow
        holder (or a Redis hiccup) into an unbounded pile-up of every
        OTHER caller waiting on that same name; a login-session lock keyed
        per-user (authn's own `login:sessions:{user_id}`) or a save()
        match_on lock keyed by caller-supplied DATA VALUES both make the
        set of lock names something a caller can influence, so "wait
        forever" was never a bound anyone chose on purpose. Pass
        `blocking_timeout=0` for redis-py's own non-blocking "fail
        immediately if held" behavior instead.

        Single Redis/Valkey instance/primary only — this is a SET NX PX
        lock plus a best-effort background heartbeat, not Redlock's
        multi-node quorum (Redlock the algorithm, coined against Redis
        originally, applies identically to a Valkey deployment — it's
        about running multiple independent instances of ANY server
        speaking this protocol, not a Redis-specific mechanism). Good
        enough for "only one of my N workers does this job right now";
        not a substitute for a real consensus system if you need
        correctness under a primary failover.
        """
        return _RenewingLock(
            self._client_or_raise(),
            name,
            timeout=timeout,
            renew_interval=renew_interval,
            blocking_timeout=blocking_timeout if blocking_timeout is not None else timeout,
            guard=self._breaker.call,
        )

    # ---- pub/sub -------------------------------------------------------- #
    async def publish(self, channel: str, message: Any) -> None:
        client = self._client_or_raise()
        await self._breaker.call(lambda: client.publish(channel, message))

    async def subscribe(self, channel: str):
        """Returns a pubsub object already subscribed to `channel`:
        `ps = await arc.redix.subscribe("events")`, then
        `async for msg in ps.listen(): ...`. (Previously returned an
        UNsubscribed pubsub and silently ignored `channel` — every caller
        had to subscribe again themselves, or got nothing.)"""
        ps = self._client_or_raise().pubsub()
        await self._breaker.call(lambda: ps.subscribe(channel))
        return ps

    # ---- pattern-based bulk delete ---------------------------------------- #
    async def scan_delete(self, pattern: str) -> int:
        """Deletes every key matching `pattern` (glob-style, e.g. "cache:*")
        using SCAN — never KEYS, which blocks the whole server while it
        walks the entire keyspace in one shot. Generic, not cache-specific:
        `arc clear-cache` (the kernel's own CLI) is what calls this with a
        handful of well-known prefixes; this method itself has no opinion
        about what any prefix means."""
        client = self._client_or_raise()
        deleted = 0
        batch: list[str] = []
        async for key in client.scan_iter(match=pattern, count=500):
            batch.append(key)
            if len(batch) >= 500:
                deleted += await client.delete(*batch)
                batch.clear()
        if batch:
            deleted += await client.delete(*batch)
        return deleted

    # ---- rate limiting (fixed window) ------------------------------------ #
    # INCR + EXPIRE as ONE atomic Lua script — the two-step version had a
    # real failure mode: a crash (or dropped connection) between INCR and
    # EXPIRE left the counter with NO TTL, permanently rate-limiting that
    # key once it crossed the limit (and `arc clear-cache` deliberately
    # never touches ratelimit:* keys, so there was no recovery path short
    # of a manual DEL). EXPIRE also refreshes only when the counter is
    # fresh, preserving the fixed-window semantics exactly.
    _RATE_LIMIT_LUA = """
    local current = redis.call('INCR', KEYS[1])
    if current == 1 then
        redis.call('EXPIRE', KEYS[1], ARGV[1])
    end
    return current
    """

    async def rate_limit(self, key: str, limit: int, window_seconds: int) -> bool:
        """Returns True if this call is within the limit for the window.

        FIXED window, not sliding: the counter resets wholesale when the
        window expires rather than ageing out individual hits. The
        consequence worth knowing is that a caller can spend its full
        budget at the very end of one window and again at the start of the
        next, so the true short-term ceiling is up to 2x `limit` across a
        window boundary. That's the standard trade-off for a
        one-round-trip counter (a sliding window needs a sorted set and
        more round trips), and it's fine for the volume-bounding job this
        does — but callers sizing a limit against a hard guarantee should
        size for 2x, and anything needing a real guarantee (account
        lockout) shouldn't be built on this at all.

        This is the hottest path in the whole system — every request that
        reaches rate_limit_middleware, plus authn's own login/forgot-
        password rate limits, calls this. `eval()` used to send the FULL
        Lua source over the wire on every single call; register_script()
        (open(), below) uploads it to the server exactly ONCE and hands
        back an AsyncScript that calls EVALSHA (just the script's hash)
        from here on — redis-py's own AsyncScript.__call__ already
        catches NoScriptError and transparently reloads-then-retries via
        EVALSHA if the server's script cache was ever flushed (a `SCRIPT
        FLUSH`, or a failover to a replica that never got it), so this
        gets the EVAL fallback for free without reimplementing it."""
        client = self._client_or_raise()
        counter_key = f"ratelimit:{key}"
        script = self._rate_limit_script
        current = await self._breaker.call(
            lambda: script(keys=[counter_key], args=[window_seconds], client=client)
        )
        return int(current) <= limit

    async def health(self) -> dict:
        """The standard report (admin/_health.py describes it); `ok` is as before."""
        try:
            pong = bool(await self._client_or_raise().ping())
        except Exception as exc:
            return {"ok": False, "error": str(exc), "checks": [{"label": "Redis", "status": "down", "detail": str(exc)}]}
        return {
            "ok": pong,
            "checks": [{"label": "Redis", "status": "ok" if pong else "down", "detail": "Answers PING" if pong else "PING failed"}],
        }


class LockStatus(str, enum.Enum):
    """What a holder can know about its lock. Only HELD means "this process is the holder".

    HELD       the last renewal succeeded and its lease has not run out.
    UNCERTAIN  a renewal failed with an error (Redis unreachable, a timeout). The key may well still
               be ours — its lease runs until the last successful renewal's expiry — but this
               process cannot confirm it. Renewal is retried; success makes it HELD again.
    LOST       final. Redis says the key is no longer ours (it expired and was taken, or deleted), or
               renewal failed until the lease ran out, after which another process may hold it.
    """

    HELD = "held"
    UNCERTAIN = "uncertain"
    LOST = "lost"


class LockLostError(LockError):
    """The holder can no longer rely on its lock: it is UNCERTAIN or LOST. Raised by
    `ensure_held()` and `run_while_held()`. A LockError, so code that already handles a lock
    that could not be acquired keeps working."""


class _RenewingLock:
    """`async with` wrapper around a redis-py Lock: acquires it, hands back
    a fencing token, keeps the TTL alive with a background heartbeat for as
    long as the `async with` block runs, and always cancels the heartbeat
    and releases on exit — even if the block raised. See
    RedixProvider.lock()'s own docstring for the full design rationale.

    The heartbeat also watches the lock. A renewal can fail, and then the holder may no longer
    be the only one inside its critical section; `status`, `at_risk`, `ensure_held()` and
    `run_while_held()` let the holder find out instead of carrying on as if nothing happened
    (the heartbeat used to die silently on any error but LockError).
    """

    #: How long a lock name's own fencing counter key is kept alive PAST
    #: its last increment — refreshed on every acquire, so any name still
    #: actually in use never loses its monotonic sequence. Long enough
    #: that no realistic gap between two legitimate acquires of the same
    #: name ever crosses it, short enough that a lock name that will never
    #: be used again (e.g. save()'s own match_on locks, keyed by
    #: caller-supplied DATA VALUES — one distinct key per distinct value
    #: ever saved, forever, under the old permanently-TTL-less shape)
    #: eventually gets reclaimed by Redis instead of leaking permanently.
    _FENCING_COUNTER_TTL_SECONDS = 30 * 24 * 3600  # 30 days
    #: Pause between attempts to take a lock someone else holds (redis-py's own default).
    _ACQUIRE_POLL_SECONDS = 0.1
    #: While renewal is failing, retry at least this often rather than once per renew_interval:
    #: the lease is running out and a retry that lands in time makes the lock HELD again.
    _RETRY_WHILE_UNCERTAIN_SECONDS = 1.0

    def __init__(
        self,
        client: redis.Redis,
        name: str,
        *,
        timeout: float,
        renew_interval: float | None,
        blocking_timeout: float | None = None,
        guard: Callable[..., Awaitable[Any]] | None = None,
    ) -> None:
        self._name = name
        self._timeout = timeout
        self._blocking_timeout = blocking_timeout
        self._guard = guard
        # A third of the TTL by default — the same margin Redlock's own
        # writeup uses: enough headroom that one slow/dropped renewal
        # doesn't cost the lock outright, without renewing so often it
        # meaningfully adds load.
        self._renew_interval = renew_interval if renew_interval is not None else timeout / 3
        self._lock = client.lock(name, timeout=timeout)
        self._client = client
        self._renew_task: asyncio.Task[None] | None = None
        self.fencing_token: int | None = None
        self._status: LockStatus | None = None  # None: not acquired (yet, or any more)
        self._reason = ""
        #: When this process can no longer be SURE it holds the key: the moment the last
        #: successful renewal (or the acquisition) was SENT plus the lease. Redis starts the lease
        #: when it processes the request, which is no earlier than when it was sent, so the key
        #: cannot expire before this.
        self._sure_until = 0.0
        #: Set whenever the lock is not (confirmed) HELD — UNCERTAIN or LOST. Cleared again if an
        #: UNCERTAIN lock is renewed in time; never cleared once LOST.
        self.at_risk = asyncio.Event()

    # ---- what the holder can ask --------------------------------------- #
    @property
    def status(self) -> LockStatus | None:
        """HELD / UNCERTAIN / LOST, or None before acquisition and after release. Also notices
        a lease that ran out while the event loop was too busy for the heartbeat to run."""
        if self._status in (LockStatus.HELD, LockStatus.UNCERTAIN) and time.monotonic() >= self._sure_until:
            self._set_status(LockStatus.LOST, "its lease ran out without a successful renewal")
        return self._status

    @property
    def is_held(self) -> bool:
        return self.status is LockStatus.HELD

    def ensure_held(self) -> None:
        """Raise LockLostError unless the lock is confirmed held. Call it before a side effect that
        must not happen twice (a fencing token protects the resource; this protects the work)."""
        status = self.status
        if status is not LockStatus.HELD:
            raise LockLostError(
                f"redix lock {self._name!r} is "
                f"{status.value if status else 'not held'}"
                + (f": {self._reason}" if self._reason else "")
            )

    async def run_while_held(self, run: Callable[[], Awaitable[T]]) -> T:
        """Run `run()` for as long as the lock is confirmed held. The moment it is not — a
        renewal failed, so leadership is UNCERTAIN or LOST — `run()` is cancelled and
        LockLostError is raised: stand down first, find out later. Whatever `run()` returns
        or raises is passed through otherwise.

        Cancelled `run()` leaves what it already started behind (a task it spawned, a request it
        sent); it only stops doing anything NEW."""
        self.ensure_held()
        work = asyncio.ensure_future(run())
        risk = asyncio.ensure_future(self.at_risk.wait())
        try:
            await asyncio.wait({work, risk}, return_when=asyncio.FIRST_COMPLETED)
            if work.done():
                return work.result()
            raise LockLostError(
                f"redix lock {self._name!r} is {self._status.value if self._status else 'not held'}"
                + (f": {self._reason}" if self._reason else "")
                + " — stopped what it protected"
            )
        finally:
            # whichever did not finish: the work when the lock was lost (or we were cancelled), the
            # wait on at_risk when the work finished first
            for task in (work, risk):
                task.cancel()
            await asyncio.gather(work, risk, return_exceptions=True)

    # ---- state changes -------------------------------------------------- #
    def _set_status(self, new: LockStatus, reason: str = "") -> None:
        old = self._status
        if old is LockStatus.LOST or old is new:
            return  # LOST is final
        self._status = new
        self._reason = reason if new is not LockStatus.HELD else ""
        if new is LockStatus.HELD:
            self.at_risk.clear()
            if old is LockStatus.UNCERTAIN:
                _logger.info("redix lock '%s': renewal succeeded again — held", self._name)
            return
        self.at_risk.set()
        if new is LockStatus.UNCERTAIN:
            _logger.warning(
                "redix lock '%s': renewal failed (%s) — whether this process still holds it is "
                "UNCERTAIN; retrying until its lease runs out in about %.1fs",
                self._name, reason, max(0.0, self._sure_until - time.monotonic()),
            )
        else:
            _logger.warning(
                "redix lock '%s': LOST (%s) — the critical section is no longer protected; "
                "relying on its fencing token to reject any now-stale writes.",
                self._name, reason,
            )

    async def _acquire(self) -> float | None:
        """Take the lock, waiting up to `blocking_timeout` (None: forever). Returns when the
        SUCCESSFUL attempt was sent (monotonic seconds) — the start of the lease — or None if
        it could not be taken in time. The same polling redis-py's blocking acquire does, done
        here so that the start of the lease is known exactly."""
        give_up_at = None if self._blocking_timeout is None else time.monotonic() + self._blocking_timeout
        while True:
            attempt_sent = time.monotonic()
            if await self._lock.acquire(blocking=False):
                return attempt_sent
            if give_up_at is not None and time.monotonic() + self._ACQUIRE_POLL_SECONDS > give_up_at:
                return None
            await asyncio.sleep(self._ACQUIRE_POLL_SECONDS)

    async def __aenter__(self) -> int:
        # Bounded, never indefinite by default — redis-py's own
        # acquire() defaults to blocking_timeout=None (wait forever),
        # which turns one slow/dead holder into an unbounded pile-up of
        # every other caller waiting on this exact name. See
        # RedixProvider.lock()'s own docstring for why "forever" was
        # never a bound anyone actually chose on purpose.
        # Refused at once while the server is known not to answer. Only taking the lock goes through the guard:
        # renewing and releasing one that is held must always really be tried.
        attempt_sent = await (self._guard(self._acquire) if self._guard else self._acquire())
        if attempt_sent is None:
            raise LockError(
                f"could not acquire redix lock {self._name!r} within "
                f"{self._blocking_timeout}s"
            )
        self._sure_until = attempt_sent + self._timeout
        self._reason = ""
        self._status = LockStatus.HELD
        # A counter key with a long, refreshed-on-every-acquire TTL (not
        # permanently TTL-less) — the sequence keeps climbing across every
        # ACTIVELY-used acquire of this same name, which is the only thing
        # the fencing guarantee actually needs: if this counter reset to 0
        # WHILE a previous (possibly still-zombie) holder's token was still
        # meaningful, a new holder could hand out a LOWER token than one
        # already in circulation, defeating the entire point. A name that
        # hasn't been acquired in _FENCING_COUNTER_TTL_SECONDS has no such
        # token anywhere left to defeat.
        pipe = self._client.pipeline()
        pipe.incr(f"{self._name}:fencing")
        pipe.expire(f"{self._name}:fencing", self._FENCING_COUNTER_TTL_SECONDS)
        fencing_value, _ = await pipe.execute()
        self.fencing_token = int(fencing_value)
        self._renew_task = asyncio.create_task(self._renew_loop())
        return self.fencing_token

    async def _renew_loop(self) -> None:
        """Keep the lease alive, and keep `status` true. Every way a renewal can go wrong is
        recorded; none of them ends this loop silently (it used to die on anything but LockError,
        leaving the holder believing it held a lock that was about to expire)."""
        try:
            while True:
                await asyncio.sleep(self._delay_until_next_attempt())
                if self._status is LockStatus.LOST:
                    return  # declared lost (even lazily, by `status`): stop keeping a lease we disowned alive
                sent = time.monotonic()
                try:
                    # Never wait past the moment the lease can run out: a hung Redis must turn
                    # into "lost" on time, not whenever the socket gives up.
                    await asyncio.wait_for(
                        self._lock.extend(self._timeout, replace_ttl=True),
                        timeout=max(0.001, self._sure_until - sent),
                    )
                except LockError:
                    # Redis answered and the key is not ours: it expired and someone else may
                    # hold it now. Final.
                    self._set_status(LockStatus.LOST, "Redis says this process no longer holds it")
                    return
                except (RedisError, OSError, asyncio.TimeoutError) as exc:
                    # Could not find out. The lease is still running until `_sure_until`.
                    if time.monotonic() >= self._sure_until:
                        self._set_status(
                            LockStatus.LOST,
                            f"renewal kept failing until the lease ran out ({type(exc).__name__}: {exc})",
                        )
                        return
                    self._set_status(LockStatus.UNCERTAIN, f"{type(exc).__name__}: {exc}")
                else:
                    self._sure_until = sent + self._timeout
                    self._set_status(LockStatus.HELD)
        except asyncio.CancelledError:
            pass

    def _delay_until_next_attempt(self) -> float:
        if self._status is LockStatus.UNCERTAIN:
            return min(
                self._renew_interval,
                self._RETRY_WHILE_UNCERTAIN_SECONDS,
                max(0.0, self._sure_until - time.monotonic()),
            )
        return self._renew_interval

    async def __aexit__(self, *exc_info: object) -> None:
        if self._renew_task is not None:
            self._renew_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._renew_task
        try:
            with contextlib.suppress(LockError):
                await self._lock.release()
        except (RedisError, OSError, asyncio.TimeoutError) as exc:
            # The work is done (or has already failed for its own reason); a lock that cannot be
            # released expires by itself. Raising here would replace the block's real outcome.
            _logger.warning(
                "redix lock '%s': could not release it (%s: %s); it expires on its own",
                self._name, type(exc).__name__, exc,
            )
        finally:
            self._status = None


def register(kernel: Any) -> None:
    kernel.settings.declare(
        URL_KEY,
        secret=True,
        type=str,
        doc="The address of the Valkey (or Redis) server, written like `redis://host:6379/0`, with `:password@` "
        "after `redis://` if it needs one. It is used for the cache, locks, the request limit and sessions. "
        "Kept as a secret because it can contain a password.",
        applies="restart",
    )
    kernel.settings.declare(
        SOCKET_TIMEOUT_MS_KEY,
        type=int,
        default=DEFAULT_SOCKET_TIMEOUT_MS,
        doc="How long, in milliseconds, ARC waits for Redis to answer or to accept a connection. When it does not, "
        "ARC checks once more, then works without Redis and asks every second whether it is back. Raise this if "
        "Redis is on a distant or slow network. 0 turns the limit off, and a stuck call can then hang for minutes.",
        applies="restart",
    )
    kernel.settings.declare(
        MAX_CONNECTIONS_KEY,
        type=int,
        default=DEFAULT_MAX_CONNECTIONS,
        doc="The most connections each ARC process (web worker, queue worker, scheduler) opens to Redis or Valkey; "
        "at least 1. They are opened only when needed. A busy web worker needs about one for each request in "
        "progress. When all are in use, a call waits `redix_pool_wait_ms` and then fails (the request limit "
        "then counts in memory, and the session cache falls back to the database); "
        "`arc_redix_pool_wait_timeouts_total` on /metrics counts this. Keep the number of processes times this "
        "below the server's own `maxclients` (10000 by default).",
        applies="restart",
    )
    kernel.settings.declare(
        POOL_WAIT_MS_KEY,
        type=int,
        default=DEFAULT_POOL_WAIT_MS,
        doc="How long, in milliseconds, a call waits for a free Redis connection when all `redix_max_connections` "
        "are in use, before it fails. 0 means fail at once.",
        applies="restart",
    )

    url = kernel.settings.get(URL_KEY, reveal=True)
    if url is None:
        raise RuntimeError(
            f"'{URL_KEY}' is not set. Run: arc settings set {URL_KEY} redis://host:6379/0 "
            f"--secret (works for a Redis or a Valkey server — same redis:// URL either way)"
        )
    arc.guard.allow("redix", [url])

    socket_timeout_ms = kernel.settings.get(SOCKET_TIMEOUT_MS_KEY)
    max_connections = kernel.settings.get(MAX_CONNECTIONS_KEY)
    pool_wait_ms = kernel.settings.get(POOL_WAIT_MS_KEY)
    if max_connections < 1:
        raise RuntimeError(f"'{MAX_CONNECTIONS_KEY}' must be at least 1, got {max_connections}.")
    if pool_wait_ms < 0:
        raise RuntimeError(f"'{POOL_WAIT_MS_KEY}' cannot be negative, got {pool_wait_ms}.")
    provider = RedixProvider(
        url, socket_timeout_ms=socket_timeout_ms, max_connections=max_connections, pool_wait_ms=pool_wait_ms
    )
    kernel.export(CAPABILITY, provider, requires=[], optional_requires=[])
