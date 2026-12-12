import fakeredis

from farmstream.api.ratelimit import RateLimiter


async def test_rate_limit_blocks_after_limit():
    r = fakeredis.FakeAsyncRedis()
    rl = RateLimiter(r, limit_per_min=3)
    results = [(await rl.check("1.2.3.4"))[0] for _ in range(5)]
    assert results == [True, True, True, False, False]
    assert (await rl.check("5.6.7.8"))[0] is True


async def test_disabled_limit():
    rl = RateLimiter(fakeredis.FakeAsyncRedis(), limit_per_min=0)
    assert (await rl.check("x"))[0] is True
