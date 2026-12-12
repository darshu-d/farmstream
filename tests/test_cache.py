import asyncio

import fakeredis
import orjson

from farmstream.api.cache import Cache


async def test_single_flight_and_hit():
    cache = Cache(fakeredis.FakeAsyncRedis(), ttl_s=5)
    calls = 0

    async def loader():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return {"v": 1}

    results = await asyncio.gather(*[cache.get_or_set("k", loader) for _ in range(20)])
    assert calls == 1
    assert all(orjson.loads(r) == {"v": 1} for r in results)
    await cache.get_or_set("k", loader)
    assert calls == 1  # served from Redis


async def test_loader_error_propagates_and_is_not_cached():
    cache = Cache(fakeredis.FakeAsyncRedis(), ttl_s=5)

    async def boom():
        raise RuntimeError("db down")

    try:
        await cache.get_or_set("k", boom)
    except RuntimeError:
        pass
    else:
        raise AssertionError("expected error")

    async def ok():
        return [1]

    assert orjson.loads(await cache.get_or_set("k", ok)) == [1]
