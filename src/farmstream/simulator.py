"""Virtual sensor fleet that publishes readings to MQTT.

Each sensor has its own baseline and a daily cycle, plus noise. A small fraction of
readings are spikes, so the anomaly detector has something to find.

Topic layout: {prefix}/{farm_id}/sensors/{sensor_id}

Examples:
    farmstream-simulator --sensors 2000 --interval 1.0
    farmstream-simulator --sensors 10000 --interval 0.5 --workers 4 --duration 120
"""

from __future__ import annotations

import argparse
import math
import multiprocessing as mp
import random
import signal
import sys
import time
import uuid

import orjson
import paho.mqtt.client as mqtt

from .config import get_settings


class VirtualSensor:
    __slots__ = ("sensor_id", "farm_id", "topic", "base", "amp", "noise", "phase")

    def __init__(self, sensor_id: str, farm_id: str, prefix: str, rng: random.Random) -> None:
        self.sensor_id = sensor_id
        self.farm_id = farm_id
        self.topic = f"{prefix}/{farm_id}/sensors/{sensor_id}"
        self.base = {
            "soil_moisture": rng.uniform(25, 45),
            "temperature": rng.uniform(22, 30),
            "humidity": rng.uniform(50, 75),
            "ph": rng.uniform(6.0, 7.2),
        }
        self.amp = {"soil_moisture": 3.0, "temperature": 4.0, "humidity": 8.0, "ph": 0.1}
        self.noise = {"soil_moisture": 0.4, "temperature": 0.25, "humidity": 0.8, "ph": 0.03}
        self.phase = rng.uniform(0, 2 * math.pi)

    def read(self, now: float, rng: random.Random, anomaly_rate: float) -> dict:
        # Compress a day into 10 minutes so the dashboard shows visible movement.
        cycle = math.sin(2 * math.pi * (now % 600) / 600 + self.phase)
        out: dict = {"sensor_id": self.sensor_id, "farm_id": self.farm_id, "ts": int(now * 1000)}
        for metric, base in self.base.items():
            v = base + self.amp[metric] * cycle + rng.gauss(0, self.noise[metric])
            out[metric] = v
        if rng.random() < anomaly_rate:
            metric = rng.choice(("soil_moisture", "temperature", "humidity"))
            out[metric] += rng.choice((-1, 1)) * rng.uniform(12, 20) * self.noise[metric] * 4
        out["soil_moisture"] = round(min(max(out["soil_moisture"], 0.0), 100.0), 2)
        out["humidity"] = round(min(max(out["humidity"], 0.0), 100.0), 2)
        out["temperature"] = round(min(max(out["temperature"], -40.0), 70.0), 2)
        out["ph"] = round(min(max(out["ph"], 0.0), 14.0), 3)
        return out


def _worker(worker_id: int, sensor_ids: list[tuple[str, str]], args: argparse.Namespace,
            counter: mp.Value, stop: mp.Event) -> None:
    signal.signal(signal.SIGINT, signal.SIG_IGN)
    settings = get_settings()
    rng = random.Random(args.seed + worker_id)
    sensors = [VirtualSensor(s, f, settings.mqtt_topic_prefix, rng) for s, f in sensor_ids]

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"sim-{uuid.uuid4().hex[:8]}-{worker_id}",
    )
    client.max_queued_messages_set(0)
    client.max_inflight_messages_set(1000)
    client.connect(args.host or settings.mqtt_host, args.port or settings.mqtt_port, keepalive=30)
    client.loop_start()

    n = len(sensors)
    # Spread each sensor's publish evenly across the interval instead of bursting.
    period = args.interval / max(n, 1)
    start = time.perf_counter()
    sent = 0
    i = 0
    local = 0
    while not stop.is_set():
        s = sensors[i]
        payload = orjson.dumps(s.read(time.time(), rng, args.anomaly_rate))
        client.publish(s.topic, payload, qos=args.qos)
        sent += 1
        local += 1
        i += 1
        if i == n:
            i = 0
        if local >= 200:
            with counter.get_lock():
                counter.value += local
            local = 0
        target = start + sent * period
        delay = target - time.perf_counter()
        if delay > 0:
            time.sleep(delay)
    with counter.get_lock():
        counter.value += local
    client.loop_stop()
    client.disconnect()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Publish simulated farm sensor readings to MQTT")
    p.add_argument("--sensors", type=int, default=1000, help="number of virtual sensors")
    p.add_argument("--farms", type=int, default=20, help="number of farms the sensors are spread over")
    p.add_argument("--interval", type=float, default=1.0, help="seconds between readings per sensor")
    p.add_argument("--workers", type=int, default=1, help="publisher processes (one MQTT connection each)")
    p.add_argument("--duration", type=float, default=0, help="stop after N seconds (0 = run forever)")
    p.add_argument("--anomaly-rate", type=float, default=0.0005, help="fraction of readings that are spikes")
    p.add_argument("--qos", type=int, default=0, choices=(0, 1))
    p.add_argument("--host", default=None)
    p.add_argument("--port", type=int, default=None)
    p.add_argument("--seed", type=int, default=42)
    args = p.parse_args(argv)

    ids = [(f"s-{i:06d}", f"farm-{i % args.farms:03d}") for i in range(args.sensors)]
    shards = [ids[w :: args.workers] for w in range(args.workers)]
    counter = mp.Value("Q", 0)
    stop = mp.Event()
    procs = [mp.Process(target=_worker, args=(w, shards[w], args, counter, stop), daemon=True)
             for w in range(args.workers) if shards[w]]
    for proc in procs:
        proc.start()

    target_rate = args.sensors / args.interval
    print(f"simulating {args.sensors} sensors on {args.farms} farms, target {target_rate:,.0f} msg/s "
          f"with {len(procs)} worker(s)", flush=True)

    def _stop(*_):
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    t0 = time.time()
    last_t, last_n = t0, 0
    try:
        while not stop.is_set():
            stop.wait(5)
            now = time.time()
            n = counter.value
            print(f"published={n:,} rate={(n - last_n) / (now - last_t):,.0f} msg/s", flush=True)
            last_t, last_n = now, n
            if args.duration and now - t0 >= args.duration:
                stop.set()
    finally:
        stop.set()
        for proc in procs:
            proc.join(timeout=5)
        elapsed = time.time() - t0
        total = counter.value
        print(orjson.dumps({"published": total, "seconds": round(elapsed, 1),
                            "avg_rate": round(total / max(elapsed, 1e-9), 1)}).decode(), flush=True)
    sys.exit(0)


if __name__ == "__main__":
    main()
