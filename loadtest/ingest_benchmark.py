"""Ingest load test: drive the simulator at increasing rates and measure what the
pipeline actually sustains, from Prometheus.

For each step it runs the simulator for --duration seconds, waits for the pipeline
to settle, then reports:
  - published rate (from the simulator itself)
  - stored rate: readings committed to TimescaleDB per second, averaged over the
    middle of the run (warm-up and tail excluded)
  - max consumer lag during the run (after a 15 s warm-up), and lag after draining
  - end-to-end latency p50/p95/p99 (sensor timestamp -> row committed)

Usage (with the compose stack running and the default simulator stopped):
  python loadtest/ingest_benchmark.py --rates 5000 10000 20000 --duration 120
"""

from __future__ import annotations

import argparse
import json
import subprocess
import time
import urllib.parse
import urllib.request
from pathlib import Path


def prom(base: str, query: str, at: float | None = None) -> float | None:
    params = {"query": query}
    if at:
        params["time"] = str(at)
    url = f"{base}/api/v1/query?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=10) as resp:
        data = json.load(resp)["data"]["result"]
    if not data:
        return None
    v = float(data[0]["value"][1])
    return None if v != v else v  # NaN -> None


def prom_range_max(base: str, query: str, start: float, end: float) -> float | None:
    params = {"query": query, "start": str(start), "end": str(end), "step": "5"}
    url = f"{base}/api/v1/query_range?{urllib.parse.urlencode(params)}"
    with urllib.request.urlopen(url, timeout=10) as resp:
        data = json.load(resp)["data"]["result"]
    vals = [float(v) for s in data for _, v in s["values"] if v != "NaN"]
    return max(vals) if vals else None


def run_step(args, rate: int) -> dict:
    # sensors * (1 / interval) = rate. Keep 1 reading/s per sensor until that needs >10k sensors.
    interval = 1.0 if rate <= 10_000 else 0.5 if rate <= 20_000 else 0.25
    sensors = int(rate * interval)
    workers = max(1, min(args.max_workers, rate // 5000 + 1))
    cmd = ["docker", "compose", "run", "--rm", "-T", "--no-deps", "simulator", "farmstream-simulator",
           "--sensors", str(sensors), "--interval", str(interval), "--workers", str(workers),
           "--farms", "50", "--duration", str(args.duration)]
    print(f"\n== target {rate:,} msg/s: {sensors:,} sensors every {interval}s, {workers} publisher(s)", flush=True)
    t0 = time.time()
    out = subprocess.run(cmd, capture_output=True, text=True, check=True, cwd=args.compose_dir).stdout
    t1 = time.time()
    sim = json.loads(out.strip().splitlines()[-1])
    time.sleep(15)  # let the tail drain and Prometheus scrape it
    window = int(args.duration * 0.6)
    mid = t0 + args.duration * 0.85  # evaluate rate() over the steady middle of the run
    p = args.prometheus
    q = lambda e: prom(p, e, at=mid)  # noqa: E731
    result = {
        "target_rate": rate,
        "sensors": sensors,
        "publishers": workers,
        "duration_s": args.duration,
        "published_rate": sim["avg_rate"],
        "mqtt_in_rate": q(f"sum(rate(bridge_mqtt_messages_total[{window}s]))"),
        "stored_rate": q(f"sum(rate(processor_readings_stored_total[{window}s]))"),
        "max_lag": prom_range_max(p, "sum(processor_consumer_lag_total)", t0 + 15, t1),
        "lag_after_drain": prom(p, "sum(processor_consumer_lag_total)"),
        "e2e_p50_s": q(f"histogram_quantile(0.5, sum by (le) (rate(processor_end_to_end_latency_seconds_bucket[{window}s])))"),
        "e2e_p95_s": q(f"histogram_quantile(0.95, sum by (le) (rate(processor_end_to_end_latency_seconds_bucket[{window}s])))"),
        "e2e_p99_s": q(f"histogram_quantile(0.99, sum by (le) (rate(processor_end_to_end_latency_seconds_bucket[{window}s])))"),
        "batch_write_p99_s": q(f"histogram_quantile(0.99, sum by (le) (rate(processor_batch_write_seconds_bucket[{window}s])))"),
    }
    print(json.dumps(result, indent=2), flush=True)
    return result


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rates", type=int, nargs="+", default=[5000, 10000, 20000])
    ap.add_argument("--duration", type=int, default=120)
    ap.add_argument("--max-workers", type=int, default=4)
    ap.add_argument("--prometheus", default="http://localhost:9090")
    ap.add_argument("--compose-dir", default=str(Path(__file__).resolve().parent.parent))
    ap.add_argument("--out", default="loadtest/results/ingest.json")
    args = ap.parse_args()
    results = [run_step(args, r) for r in args.rates]
    Path(args.out).parent.mkdir(parents=True, exist_ok=True)
    Path(args.out).write_text(json.dumps(results, indent=2))
    print(f"\nwrote {args.out}")


if __name__ == "__main__":
    main()
