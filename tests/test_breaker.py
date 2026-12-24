"""When Redis stops answering, redix finds out once and then says so at once, instead of every call waiting.

Runs against a real server (ARC_TEST_REDIS_URL, skipped otherwise) through a small proxy that can be frozen: it keeps
connections open and accepts new ones but passes nothing on, which is what a stopped process looks like."""

import asyncio
import os
import time
import uuid
from urllib.parse import urlparse

import pytest

URL = os.environ.get("ARC_TEST_REDIS_URL")
pytestmark = pytest.mark.skipif(not URL, reason="ARC_TEST_REDIS_URL not set")

from redis.exceptions import ConnectionError as RedisConnectionError  # noqa: E402

from redix import RedixProvider, RedixUnavailable  # noqa: E402

LIMIT = 0.3


class Proxy:
    def __init__(self):
        self.flowing = asyncio.Event()
        self.flowing.set()
        self.accepted = 0
        self.tasks = set()

    async def start(self):
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def _serve(self, reader, writer):
        self.accepted += 1
        self.tasks.add(asyncio.current_task())
        up = urlparse(URL)
        up_reader, up_writer = await asyncio.open_connection(up.hostname, up.port or 6379)

        async def pump(src, dst):
            while data := await src.read(65536):
                await self.flowing.wait()
                dst.write(data)
                await dst.drain()

        try:
            await asyncio.wait(
                [asyncio.ensure_future(pump(reader, up_writer)), asyncio.ensure_future(pump(up_reader, writer))],
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            writer.close()
            up_writer.close()

    async def stop(self):
        self.server.close()
        for t in self.tasks:
            t.cancel()


def with_proxy(body, **options):
    async def run():
        proxy = Proxy()
        port = await proxy.start()
        redix = RedixProvider(f"redis://127.0.0.1:{port}/0", **{"socket_timeout_ms": int(LIMIT * 1000), **options})
        await redix.open()
        try:
            await asyncio.wait_for(body(redix, proxy, f"arctest:{uuid.uuid4().hex[:8]}"), 20)
        finally:
            proxy.flowing.set()
            await redix.close()
            await proxy.stop()

    asyncio.run(run())


async def failing(call):
    """(the error, the seconds it took)"""
    t = time.monotonic()
    with pytest.raises(Exception) as caught:
        await call
    return caught.value, time.monotonic() - t


async def until_back(redix):
    deadline = time.monotonic() + 5
    while redix.metrics()["unavailable"]:
        assert time.monotonic() < deadline, "it never came back"
        await asyncio.sleep(0.05)


def test_the_first_call_waits_twice_the_limit_at_most_and_the_next_not_at_all():
    async def body(redix, proxy, key):
        await redix.set(key, "v", ex=30)
        proxy.flowing.clear()
        _, first = await failing(redix.get(key))
        assert LIMIT * 0.9 < first < LIMIT * 2 + 0.4
        calls = [redix.get(key), redix.set(key, "x"), redix.rate_limit(key, 5, 60), redix.publish(key, "x"), redix.subscribe(key)]
        for call in calls:
            error, seconds = await failing(call)
            assert isinstance(error, RedixUnavailable) and isinstance(error, RedisConnectionError)
            assert seconds < 0.05
        assert redix.metrics()["unavailable"] == 1
        assert (await redix.health())["ok"] is False

        proxy.flowing.set()
        await until_back(redix)
        assert await redix.get(key) == b"v"
        assert redix.metrics()["unavailable_total"] == 1

    with_proxy(body)


def test_many_calls_failing_together_share_one_check():
    async def body(redix, proxy, key):
        await asyncio.gather(*(redix.get(key) for _ in range(20)))
        before = proxy.accepted
        proxy.flowing.clear()
        t = time.monotonic()
        await asyncio.gather(*(failing(redix.get(key)) for _ in range(20)))
        assert time.monotonic() - t < LIMIT * 2 + 0.4
        assert proxy.accepted - before == 1 and redix.metrics()["unavailable_total"] == 1

    with_proxy(body)


def test_one_slow_answer_does_not_give_up_on_the_server():
    async def body(redix, proxy, key):
        await redix.get(key)
        proxy.flowing.clear()
        call = asyncio.ensure_future(failing(redix.get(key)))
        await asyncio.sleep(LIMIT + 0.1)  # the call has run out; the check is waiting for its answer
        proxy.flowing.set()
        error, _ = await call
        assert not isinstance(error, RedixUnavailable)
        assert redix.metrics()["unavailable_total"] == 0
        assert await redix.get(key) is None

    with_proxy(body)


def test_a_healthy_server_is_never_polled():
    async def body(redix, proxy, key):
        await redix.get(key)
        before = proxy.accepted
        await asyncio.sleep(1.5)
        assert proxy.accepted == before

    with_proxy(body)


def test_a_delete_is_really_tried_and_raises_when_it_did_not_happen():
    async def body(redix, proxy, key):
        await redix.set(key, "stale", ex=30)
        proxy.flowing.clear()
        await failing(redix.get(key))
        error, seconds = await failing(redix.delete(key))
        assert not isinstance(error, RedixUnavailable) and seconds > LIMIT * 0.9
        proxy.flowing.set()  # the server is back, and the next background check has not run yet
        assert redix.metrics()["unavailable"] == 1
        await redix.delete(key)
        await until_back(redix)
        assert await redix.get(key) is None

    with_proxy(body)


def test_a_lock_is_refused_not_pretended():
    async def body(redix, proxy, key):
        proxy.flowing.clear()
        await failing(redix.get(key))
        entered = False

        async def take():
            nonlocal entered
            async with redix.lock(key):
                entered = True

        error, seconds = await failing(take())
        assert isinstance(error, RedixUnavailable) and seconds < 0.05 and not entered
        proxy.flowing.set()
        await until_back(redix)
        await take()
        assert entered

    with_proxy(body)


def test_a_quiet_subscription_outlives_the_limit():
    async def body(redix, proxy, key):
        ps = await redix.subscribe(key)
        messages = ps.listen()
        assert (await anext(messages))["type"] == "subscribe"
        waiting = asyncio.ensure_future(anext(messages))
        await asyncio.sleep(LIMIT * 4)
        assert not waiting.done()
        await redix.publish(key, "hello")
        assert (await asyncio.wait_for(waiting, 2))["data"] == b"hello"
        await ps.aclose()

    with_proxy(body)


def test_a_full_pool_is_not_taken_for_a_dead_server():
    async def body(redix, proxy, key):
        held = await redix._pool.get_connection()
        await failing(redix.get(key))
        assert redix.metrics()["unavailable_total"] == 0
        await redix._pool.release(held)
        await redix.get(key)

    with_proxy(body, max_connections=1, pool_wait_ms=100)
