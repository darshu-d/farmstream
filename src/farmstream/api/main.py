"""FarmStream HTTP and WebSocket API.

Run with:  uvicorn farmstream.api.main:app --host 0.0.0.0 --port 8000
"""

from __future__ import annotations

import logging
import os
import re
import time
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request, WebSocket
from fastapi.responses import JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from prometheus_client import Counter, Histogram, make_asgi_app
from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool
from redis.asyncio import Redis

from ..config import get_settings
from ..logging_setup import setup_logging
from .cache import Cache
from .hub import Hub
from .ratelimit import RateLimiter

log = logging.getLogger("farmstream.api")

REQUESTS = Counter("api_http_requests_total", "HTTP requests", ["method", "route", "status"])
LATENCY = Histogram("api_http_request_duration_seconds", "HTTP request latency", ["route"],
                    buckets=(0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5))

ID_RE = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
STATIC_DIR = Path(__file__).resolve().parent.parent / "static"


def _check_id(value: str, name: str) -> str:
    if not ID_RE.match(value):
        raise HTTPException(status_code=422, detail=f"invalid {name}")
    return value


def json_response(body: bytes, status: int = 200) -> Response:
    return Response(content=body, status_code=status, media_type="application/json")


@asynccontextmanager
async def lifespan(app: FastAPI):
    setup_logging()
    s = get_settings()
    pool = AsyncConnectionPool(s.database_url, min_size=2, max_size=int(os.environ.get("DB_POOL_MAX", 20)),
                               kwargs={"row_factory": dict_row, "autocommit": True}, open=False)
    await pool.open(wait=False)
    redis = Redis.from_url(s.redis_url, socket_connect_timeout=2)
    hub = Hub(redis)
    await hub.start()
    app.state.settings = s
    app.state.pool = pool
    app.state.redis = redis
    app.state.cache = Cache(redis, s.cache_ttl_s)
    app.state.limiter = RateLimiter(redis, s.rate_limit_per_min)
    app.state.hub = hub
    yield
    await hub.stop()
    await pool.close()
    await redis.aclose()


app = FastAPI(title="FarmStream API", version="0.1.0", lifespan=lifespan)
app.mount("/metrics", make_asgi_app())


@app.middleware("http")
async def observe_and_limit(request: Request, call_next):
    path = request.url.path
    if path.startswith("/api/") and path != "/api/health":
        client = request.headers.get("x-forwarded-for", "").split(",")[0].strip() or (
            request.client.host if request.client else "unknown")
        allowed, remaining, reset = await request.app.state.limiter.check(client)
        if not allowed:
            REQUESTS.labels(request.method, "rate_limited", 429).inc()
            return JSONResponse({"detail": "rate limit exceeded"}, status_code=429,
                                headers={"Retry-After": str(reset)})
    t0 = time.perf_counter()
    response = await call_next(request)
    route = request.scope.get("route")
    label = getattr(route, "path", "static" if not path.startswith(("/api", "/metrics")) else "unmatched")
    if not label.startswith("/metrics"):
        LATENCY.labels(label).observe(time.perf_counter() - t0)
        REQUESTS.labels(request.method, label, response.status_code).inc()
    return response


async def _fetch(request: Request, sql: str, params: tuple = ()) -> list[dict]:
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute(sql, params)
        return await cur.fetchall()


@app.get("/api/health")
async def health(request: Request):
    status = {"database": "ok", "redis": "ok"}
    try:
        await _fetch(request, "SELECT 1")
    except Exception as exc:
        status["database"] = f"error: {exc.__class__.__name__}"
    try:
        await request.app.state.redis.ping()
    except Exception as exc:
        status["redis"] = f"error: {exc.__class__.__name__}"
    ok = all(v == "ok" for v in status.values())
    return JSONResponse({"status": "ok" if ok else "degraded", **status}, status_code=200 if ok else 503)


@app.get("/api/farms")
async def farms(request: Request):
    async def load():
        return await _fetch(request, """
            SELECT farm_id,
                   count(DISTINCT sensor_id)                         AS sensors,
                   sum(samples)::bigint                              AS samples_15m,
                   (sum(soil_moisture_avg * samples) / sum(samples))::float8 AS soil_moisture,
                   (sum(temperature_avg * samples) / sum(samples))::float8   AS temperature,
                   (sum(humidity_avg * samples) / sum(samples))::float8      AS humidity,
                   (sum(ph_avg * samples) / sum(samples))::float8            AS ph,
                   max(bucket)                                        AS last_bucket
            FROM readings_1m
            WHERE bucket > now() - INTERVAL '15 minutes'
            GROUP BY farm_id ORDER BY farm_id""")
    return json_response(await request.app.state.cache.get_or_set("farms", load))


@app.get("/api/farms/{farm_id}/history")
async def farm_history(request: Request, farm_id: str, minutes: int = Query(60, ge=1, le=7 * 24 * 60)):
    _check_id(farm_id, "farm_id")
    use_hourly = minutes > 24 * 60

    async def load():
        if use_hourly:
            sql = """SELECT bucket, samples::bigint AS samples, soil_moisture_avg::float8 AS soil_moisture,
                            temperature_avg::float8 AS temperature, humidity_avg::float8 AS humidity,
                            ph_avg::float8 AS ph
                     FROM farm_readings_1h WHERE farm_id = %s AND bucket > now() - make_interval(mins => %s)
                     ORDER BY bucket"""
        else:
            sql = """SELECT bucket, sum(samples)::bigint AS samples,
                            (sum(soil_moisture_avg * samples) / sum(samples))::float8 AS soil_moisture,
                            (sum(temperature_avg * samples) / sum(samples))::float8   AS temperature,
                            (sum(humidity_avg * samples) / sum(samples))::float8      AS humidity,
                            (sum(ph_avg * samples) / sum(samples))::float8            AS ph
                     FROM readings_1m WHERE farm_id = %s AND bucket > now() - make_interval(mins => %s)
                     GROUP BY bucket ORDER BY bucket"""
        return {"farm_id": farm_id, "resolution": "1h" if use_hourly else "1m",
                "points": await _fetch(request, sql, (farm_id, minutes))}

    return json_response(await request.app.state.cache.get_or_set(f"farm_hist:{farm_id}:{minutes}", load))


@app.get("/api/sensors/{sensor_id}/history")
async def sensor_history(request: Request, sensor_id: str, minutes: int = Query(60, ge=1, le=24 * 60)):
    _check_id(sensor_id, "sensor_id")

    async def load():
        rows = await _fetch(request, """
            SELECT bucket, samples, soil_moisture_avg AS soil_moisture, soil_moisture_min, soil_moisture_max,
                   temperature_avg AS temperature, temperature_min, temperature_max,
                   humidity_avg AS humidity, ph_avg AS ph
            FROM readings_1m WHERE sensor_id = %s AND bucket > now() - make_interval(mins => %s)
            ORDER BY bucket""", (sensor_id, minutes))
        return {"sensor_id": sensor_id, "resolution": "1m", "points": rows}

    return json_response(await request.app.state.cache.get_or_set(f"sensor_hist:{sensor_id}:{minutes}", load))


@app.get("/api/sensors/{sensor_id}/latest")
async def sensor_latest(request: Request, sensor_id: str):
    _check_id(sensor_id, "sensor_id")
    rows = await _fetch(request, """
        SELECT time, sensor_id, farm_id, soil_moisture, temperature, humidity, ph
        FROM readings WHERE sensor_id = %s AND time > now() - INTERVAL '1 day'
        ORDER BY time DESC LIMIT 1""", (sensor_id,))
    if not rows:
        raise HTTPException(status_code=404, detail="no recent readings for this sensor")
    return rows[0]


@app.get("/api/alerts")
async def alerts(request: Request, farm_id: str | None = None, limit: int = Query(50, ge=1, le=500)):
    if farm_id:
        _check_id(farm_id, "farm_id")

    async def load():
        if farm_id:
            return await _fetch(request, """
                SELECT time, sensor_id, farm_id, metric, value, mean, std, zscore FROM alerts
                WHERE farm_id = %s AND time > now() - INTERVAL '7 days' ORDER BY time DESC LIMIT %s""",
                                (farm_id, limit))
        return await _fetch(request, """
            SELECT time, sensor_id, farm_id, metric, value, mean, std, zscore FROM alerts
            WHERE time > now() - INTERVAL '7 days' ORDER BY time DESC LIMIT %s""", (limit,))

    return json_response(await request.app.state.cache.get_or_set(f"alerts:{farm_id}:{limit}", load, ttl=2))


@app.get("/api/live")
async def live_snapshot(request: Request, farm_id: str | None = None):
    """The same merged snapshot the WebSocket pushes, for clients that prefer polling."""
    from .hub import merge_snapshots

    return merge_snapshots(request.app.state.hub.current_snapshots(), farm_id)


@app.websocket("/ws/live")
async def ws_live(ws: WebSocket, farm_id: str | None = None):
    if farm_id and not ID_RE.match(farm_id):
        await ws.close(code=1008)
        return
    await ws.accept()
    await ws.app.state.hub.serve(ws, farm_id)


if STATIC_DIR.is_dir():
    app.mount("/", StaticFiles(directory=STATIC_DIR, html=True), name="dashboard")
