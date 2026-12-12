"""WebSocket fan-out hub.

Each API process holds one Redis subscription and fans messages out to all of its
WebSocket clients. Processors publish per-second partial snapshots (sums and counts per
farm); the hub merges the latest snapshot from every processor replica into one view.

Every client has a bounded queue. A slow client loses old messages instead of slowing
down everyone else.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from dataclasses import dataclass, field

import orjson
from fastapi import WebSocket
from prometheus_client import Counter, Gauge
from redis.asyncio import Redis

from ..models import METRICS

log = logging.getLogger("farmstream.hub")

LIVE_CHANNEL = "farmstream:live"
ALERT_CHANNEL = "farmstream:alerts"

WS_CLIENTS = Gauge("api_websocket_clients", "Connected WebSocket clients")
WS_SENT = Counter("api_websocket_messages_sent_total", "Messages sent to WebSocket clients")
WS_DROPPED = Counter("api_websocket_messages_dropped_total", "Messages dropped for slow clients")


@dataclass(eq=False)
class Client:
    ws: WebSocket
    farm_id: str | None
    queue: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=64))

    def offer(self, msg: bytes) -> None:
        if self.queue.full():
            with contextlib.suppress(asyncio.QueueEmpty):
                self.queue.get_nowait()
            WS_DROPPED.inc()
        self.queue.put_nowait(msg)


def merge_snapshots(snapshots: list[dict], farm_id: str | None = None) -> dict:
    """Combine partial per-farm sums from several processors into averages."""
    farms: dict[str, dict[str, float]] = {}
    rate = 0.0
    for snap in snapshots:
        window = snap.get("window_s") or 1.0
        rate += snap.get("count", 0) / window
        for fid, f in snap.get("farms", {}).items():
            if farm_id and fid != farm_id:
                continue
            acc = farms.setdefault(fid, dict.fromkeys(("n", *METRICS), 0.0))
            for k in acc:
                acc[k] += f.get(k, 0.0)
    out = {}
    for fid, acc in sorted(farms.items()):
        n = acc["n"] or 1
        out[fid] = {"n": int(acc["n"]), **{m: round(acc[m] / n, 3) for m in METRICS}}
    return {"type": "snapshot", "ts": int(time.time() * 1000), "msgs_per_sec": round(rate, 1),
            "processors": len(snapshots), "farms": out}


class Hub:
    def __init__(self, redis: Redis) -> None:
        self.redis = redis
        self.clients: set[Client] = set()
        self.latest: dict[str, tuple[float, dict]] = {}
        self._tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        self._tasks = [asyncio.create_task(self._listen()), asyncio.create_task(self._tick())]

    async def stop(self) -> None:
        for t in self._tasks:
            t.cancel()
        for t in self._tasks:
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await t

    async def _listen(self) -> None:
        while True:
            try:
                pubsub = self.redis.pubsub()
                await pubsub.subscribe(LIVE_CHANNEL, ALERT_CHANNEL)
                log.info("hub subscribed to redis")
                async for msg in pubsub.listen():
                    if msg.get("type") != "message":
                        continue
                    channel = msg["channel"].decode() if isinstance(msg["channel"], bytes) else msg["channel"]
                    data = orjson.loads(msg["data"])
                    if channel == LIVE_CHANNEL:
                        self.latest[data.get("worker", "?")] = (time.monotonic(), data)
                    else:
                        payload = orjson.dumps({"type": "alert", **data})
                        for c in list(self.clients):
                            if c.farm_id is None or c.farm_id == data.get("farm_id"):
                                c.offer(payload)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("hub redis listener failed (%s), reconnecting", exc)
                await asyncio.sleep(1)

    def current_snapshots(self) -> list[dict]:
        cutoff = time.monotonic() - 3.0
        for worker in [w for w, (t, _) in self.latest.items() if t < cutoff]:
            del self.latest[worker]
        return [snap for _, snap in self.latest.values()]

    async def _tick(self) -> None:
        while True:
            await asyncio.sleep(1.0)
            if not self.clients:
                continue
            snaps = self.current_snapshots()
            cache: dict[str | None, bytes] = {}
            for c in list(self.clients):
                if c.farm_id not in cache:
                    cache[c.farm_id] = orjson.dumps(merge_snapshots(snaps, c.farm_id))
                c.offer(cache[c.farm_id])

    async def serve(self, ws: WebSocket, farm_id: str | None) -> None:
        client = Client(ws, farm_id)
        self.clients.add(client)
        WS_CLIENTS.inc()
        sender = asyncio.create_task(self._send_loop(client))
        try:
            # We do not expect client messages; this just notices disconnects.
            while True:
                await ws.receive_text()
        except Exception:
            pass
        finally:
            sender.cancel()
            self.clients.discard(client)
            WS_CLIENTS.dec()

    async def _send_loop(self, client: Client) -> None:
        try:
            while True:
                msg = await client.queue.get()
                await client.ws.send_text(msg.decode())
                WS_SENT.inc()
        except Exception:
            pass
