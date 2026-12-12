"""Read-through JSON cache in Redis for hot API queries, with single-flight loading.

Without single-flight, every request that arrives while a popular key is expired runs
the same query at once (a cache stampede). Under load testing that exhausted the
database pool and pushed p95 latency into seconds. Here, concurrent misses for one key
inside one API process wait for a single loader and share its result.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from typing import Any

import orjson
from prometheus_client import Counter
from redis.asyncio import Redis
from redis.exceptions import RedisError

log = logging.getLogger("farmstream.cache")
CACHE = Counter("api_cache_requests_total", "Cache lookups", ["result"])


class Cache:
    def __init__(self, redis: Redis, ttl_s: int) -> None:
        self.redis = redis
        self.ttl = ttl_s
        self._inflight: dict[str, asyncio.Future] = {}

    async def get_or_set(self, key: str, loader: Callable[[], Awaitable[Any]], ttl: int | None = None) -> bytes:
        try:
            hit = await self.redis.get(key)
        except RedisError:
            hit = None
        if hit is not None:
            CACHE.labels("hit").inc()
            return hit

        pending = self._inflight.get(key)
        if pending is not None:
            CACHE.labels("coalesced").inc()
            return await asyncio.shield(pending)

        CACHE.labels("miss").inc()
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._inflight[key] = fut
        try:
            body = orjson.dumps(await loader())
            fut.set_result(body)
        except BaseException as exc:
            fut.set_exception(exc)
            fut.exception()  # mark retrieved so asyncio does not warn when nobody else waited
            raise
        finally:
            self._inflight.pop(key, None)
        try:
            await self.redis.set(key, body, ex=ttl or self.ttl)
        except RedisError as exc:
            log.debug("cache set failed: %s", exc)
        return body
