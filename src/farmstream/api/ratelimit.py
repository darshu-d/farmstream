"""Fixed-window rate limiting in Redis, shared by every API replica."""

from __future__ import annotations

import logging
import time

from redis.asyncio import Redis
from redis.exceptions import RedisError

log = logging.getLogger("farmstream.ratelimit")


class RateLimiter:
    def __init__(self, redis: Redis, limit_per_min: int) -> None:
        self.redis = redis
        self.limit = limit_per_min

    async def check(self, client_key: str) -> tuple[bool, int, int]:
        """Return (allowed, remaining, seconds_until_reset). Fails open if Redis is down."""
        if self.limit <= 0:
            return True, 0, 0
        now = int(time.time())
        window = now // 60
        key = f"rl:{client_key}:{window}"
        try:
            pipe = self.redis.pipeline()
            pipe.incr(key)
            pipe.expire(key, 61)
            count, _ = await pipe.execute()
        except RedisError as exc:
            log.warning("rate limiter unavailable, allowing request: %s", exc)
            return True, self.limit, 0
        reset = 60 - (now % 60)
        return count <= self.limit, max(self.limit - count, 0), reset
