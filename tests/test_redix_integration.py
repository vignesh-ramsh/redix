"""redix against a real Redis/Valkey (ARC_TEST_REDIS_URL, e.g. redis://127.0.0.1:6379/15; skipped otherwise).

Added for the v1 readiness pass: redix had no tests at all, yet every request touches it (rate limits, the session
cache, locks). Every key this file creates lives under the prefix `arctest:<random>:` and is removed afterwards, so it
is safe to point at a database that holds other keys — but use a scratch one anyway.

What matters: the fixed-window limiter is exact under concurrency, `set(nx=True)` lets exactly one racer win, a lock
excludes others and hands out strictly increasing fencing tokens, the lock's heartbeat keeps it past its own TTL, and a
dead server surfaces as an error (which callers degrade on) — never as a hang.
"""

import asyncio
import os
import time
import uuid

import pytest

URL = os.environ.get("ARC_TEST_REDIS_URL")
pytestmark = pytest.mark.skipif(not URL, reason="ARC_TEST_REDIS_URL not set")

from redix import LockLostError, LockStatus, RedixProvider  # noqa: E402


@pytest.fixture
async def redix():
    p = RedixProvider(URL, socket_timeout_ms=2000)
    await p.open()
    prefix = f"arctest:{uuid.uuid4().hex[:8]}:"
    p.k = lambda name: prefix + name
    yield p
    await p.scan_delete(prefix + "*")
    await p.scan_delete("ratelimit:" + prefix + "*")
    await p.close()


class TestConstruction:
    @pytest.mark.parametrize("kwargs", [{"max_connections": 0}, {"pool_wait_ms": -1}])
    def test_nonsense_pool_settings_are_refused(self, kwargs):
        with pytest.raises(ValueError):
            RedixProvider("redis://127.0.0.1:1/0", **kwargs)

    async def test_a_closed_provider_says_so_instead_of_hanging(self):
        p = RedixProvider(URL)
        assert not p.is_open
        with pytest.raises(Exception):
            await p.get("x")


class TestCache:
    async def test_set_get_delete_and_expiry(self, redix):
        k = redix.k("a")
        assert await redix.set(k, "v") is True
        assert await redix.get(k) in (b"v", "v")
        await redix.delete(k)
        assert await redix.get(k) is None
        await redix.set(k, "v", ex=1)
        await asyncio.sleep(1.3)
        assert await redix.get(k) is None

    async def test_nx_lets_exactly_one_of_many_racers_win(self, redix):
        k = redix.k("claim")
        wins = await asyncio.gather(*[redix.set(k, str(i), nx=True) for i in range(50)])
        assert sum(wins) == 1

    async def test_scan_delete_removes_only_what_matches(self, redix):
        for i in range(1200):  # more than one SCAN/DELETE batch
            await redix.set(redix.k(f"bulk:{i}"), "x")
        await redix.set(redix.k("keep"), "x")
        assert await redix.scan_delete(redix.k("bulk:*")) == 1200
        assert await redix.get(redix.k("keep")) is not None


class TestRateLimit:
    async def test_within_the_limit_then_refused(self, redix):
        k = redix.k("rl")
        got = [await redix.rate_limit(k, 5, 60) for _ in range(8)]
        assert got == [True] * 5 + [False] * 3

    async def test_concurrent_callers_are_counted_exactly(self, redix):
        k = redix.k("rl-conc")
        got = await asyncio.gather(*[redix.rate_limit(k, 100, 60) for _ in range(300)])
        assert sum(got) == 100  # the Lua script is atomic: no lost increments, no over-admission

    async def test_the_window_resets(self, redix):
        k = redix.k("rl-window")
        assert [await redix.rate_limit(k, 1, 1) for _ in range(3)] == [True, False, False]
        await asyncio.sleep(1.2)
        assert await redix.rate_limit(k, 1, 1) is True

    async def test_a_counter_always_has_a_ttl_so_it_can_never_block_forever(self, redix):
        k = redix.k("rl-ttl")
        await redix.rate_limit(k, 1, 30)
        ttl = await redix._client.ttl("ratelimit:" + k)
        assert 0 < ttl <= 30

    async def test_keys_do_not_interfere(self, redix):
        assert await redix.rate_limit(redix.k("u1"), 1, 60) is True
        assert await redix.rate_limit(redix.k("u2"), 1, 60) is True


class TestLock:
    async def test_it_excludes_others_and_releases(self, redix):
        name = redix.k("lock")
        async with redix.lock(name, timeout=5, blocking_timeout=0):
            with pytest.raises(Exception):  # a second taker with no patience is turned away
                async with redix.lock(name, timeout=5, blocking_timeout=0):
                    pytest.fail("two holders at once")
        async with redix.lock(name, timeout=5, blocking_timeout=0):  # free again after release
            pass

    async def test_fencing_tokens_only_ever_go_up(self, redix):
        name = redix.k("fence")
        seen = []
        for _ in range(5):
            async with redix.lock(name, timeout=5) as token:
                seen.append(token)
        assert seen == sorted(seen) and len(set(seen)) == 5

    async def test_the_lock_is_released_even_if_the_block_raises(self, redix):
        name = redix.k("raises")
        with pytest.raises(RuntimeError):
            async with redix.lock(name, timeout=5, blocking_timeout=0):
                raise RuntimeError("boom")
        async with redix.lock(name, timeout=5, blocking_timeout=0):
            pass

    async def test_a_waiter_gets_in_once_the_holder_leaves(self, redix):
        name, order = redix.k("handoff"), []

        async def holder():
            async with redix.lock(name, timeout=5):
                order.append("A in")
                await asyncio.sleep(0.5)
                order.append("A out")

        async def waiter():
            await asyncio.sleep(0.1)
            async with redix.lock(name, timeout=5, blocking_timeout=3):
                order.append("B in")

        await asyncio.gather(holder(), waiter())
        assert order == ["A in", "A out", "B in"]

    async def test_the_heartbeat_keeps_the_lock_past_its_own_ttl(self, redix):
        name = redix.k("renew")
        async with redix.lock(name, timeout=1, renew_interval=0.3) as lk:
            await asyncio.sleep(2.5)  # 2.5x the TTL: only the heartbeat can have kept it
            with pytest.raises(Exception):
                async with redix.lock(name, timeout=1, blocking_timeout=0):
                    pytest.fail("the lock lapsed under a live holder")

    async def test_a_holder_finds_out_when_its_lock_was_taken_away(self, redix):
        name = redix.k("stolen")
        lock = redix.lock(name, timeout=2, renew_interval=0.2)
        async with lock:
            assert lock.status is LockStatus.HELD
            await redix._client.delete(name)  # someone / something removed our key
            await redix._client.set(name, "intruder", px=5000)
            await asyncio.sleep(0.8)
            assert lock.status is LockStatus.LOST
            with pytest.raises(LockLostError):
                lock.ensure_held()


class TestPubSub:
    async def test_a_subscriber_receives_what_is_published(self, redix):
        ch = redix.k("chan")
        ps = await redix.subscribe(ch)
        try:
            await redix.publish(ch, "hello")
            deadline = time.monotonic() + 3
            got = None
            while time.monotonic() < deadline:
                msg = await ps.get_message(ignore_subscribe_messages=True, timeout=0.5)
                if msg:
                    got = msg["data"]
                    break
            assert got in (b"hello", "hello")
        finally:
            await ps.aclose()


class TestHealthAndFailure:
    async def test_health_is_ok_on_a_live_server(self, redix):
        assert (await redix.health())["ok"] is True

    async def test_a_dead_server_is_an_error_fast_not_a_hang(self):
        p = RedixProvider("redis://127.0.0.1:1/0", socket_timeout_ms=500)
        await p.open()
        t = time.monotonic()
        with pytest.raises(Exception):
            await p.get("x")
        assert time.monotonic() - t < 3
        h = await p.health()
        assert h["ok"] is False and h["checks"][0]["status"] == "down"
        await p.close()

    async def test_pool_exhaustion_fails_after_the_configured_wait_and_is_counted(self):
        p = RedixProvider(URL, max_connections=1, pool_wait_ms=300, socket_timeout_ms=2000)
        await p.open()
        try:
            held = await p._pool.get_connection()  # take the only connection
            t = time.monotonic()
            with pytest.raises(Exception):
                await p.get("x")
            assert 0.2 < time.monotonic() - t < 2
            assert p.metrics()["pool_wait_timeouts_total"] >= 1
            await p._pool.release(held)
            await p.get("x")  # and it recovers as soon as the connection is back
        finally:
            await p.close()
