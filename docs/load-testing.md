# Load testing

Two tools, both in `loadtest/`:

- **`ingest_benchmark.py`** drives the simulator at a fixed rate for each step and reads what the
  pipeline actually achieved from Prometheus: rate of rows committed to TimescaleDB, consumer
  lag, and end-to-end latency (sensor timestamp to database commit).
- **`k6-api.js`** (k6) runs a constant arrival rate of REST queries (farm list, farm history,
  sensor history, alerts, randomised over 50 farms and 5,000 sensors) plus a pool of WebSocket
  clients that measure how old each snapshot is when it arrives.

Setup: one 4-core / 16 GB Linux VM running everything: Mosquitto, Redpanda (1 broker), TimescaleDB,
Redis, 2 bridges, 4 processors, the API, Prometheus, Grafana and the load generator itself.
The raw results are in `loadtest/results/`.

## Ingest (120 s per step)

| Target msg/s | Published/s | Stored in TimescaleDB/s | Max consumer lag | Latency p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5,000 | 4,958 | 5,000 | 1,036 | 0.17 s | 0.41 s | 0.49 s |
| 10,000 | 9,915 | 10,006 | 2,329 | 0.19 s | 0.46 s | 0.59 s |
| 15,000 | 14,873 | 14,982 | 3,476 | 0.22 s | 0.48 s | 0.76 s |
| 20,000 | 19,830 | 19,994 | 4,827 | 0.24 s | 0.48 s | 0.50 s |
| **25,000** | **24,787** | **24,979** | 7,677 | 0.33 s | 0.50 s | **0.89 s** |
| 30,000 (90 s) | 29,658 | 32,449 * | 130,841 | 2.83 s | 4.78 s | 4.96 s |
| 40,000 (90 s) | 39,536 | 28,760 | 953,036 | 18 s | 29 s | >29 s |

\* Catching up on its own backlog. At 30,000/s lag builds up and drains, so the pipeline keeps up
but latency rises to seconds; at 40,000/s it falls behind. **The sustainable ceiling on this
machine is about 25,000 messages per second.** At that point the 4 cores are saturated, with the
load generator alone using more than one core; TimescaleDB, the bridges and Redpanda take most
of the rest. Lag returned to zero after every step.

![Throughput and latency in Grafana during the ingest steps](loadtest-grafana.png)

**No message loss.** At ~20,000 msg/s for 60 s the simulator published 1,199,510 messages, the
bridges received 1,199,510 and TimescaleDB gained exactly 1,199,510 rows. In a second run at
10,000 msg/s one processor was killed with `SIGKILL` 20 seconds in and restarted 15 seconds later:
599,837 published, 599,837 stored. Its partitions were redelivered from the last committed
offset, and replayed rows were dropped by the primary key.

## API and WebSockets (60 s per step, with 5,000 msg/s of ingest running)

| REST load | WebSocket clients | Achieved req/s | p50 | p95 | Errors | Snapshot age p50 / p95 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 500 req/s | 200 | 496 | 1.5 ms | **22 ms** | 0 % | 15 ms / 56 ms |
| 1,000 req/s | 200 | 954 | 96 ms | 494 ms | 0 % | 18 ms / 71 ms |

One API process (one uvicorn worker) handles about 500 req/s comfortably and saturates near
1,000. It is stateless, so the answer above that is more replicas (the Kubernetes HPA scales the
API on CPU).

## What load testing found

Three real bugs only showed up under load:

1. **Alert storm.** The first anomaly detector left anomalous values out of its rolling window to
   keep the baseline clean. When a sensor's level genuinely shifted, every later reading looked
   anomalous: one run produced 670,000 alerts. Now every value enters the window after it is
   scored, so a lasting shift raises a few alerts and settles (`tests/test_anomaly.py`).
2. **Stalled consumers.** With database writes moved to a second thread, the writer committed
   Kafka offsets itself. That call blocked behind the main thread's poll, and partitions stopped
   moving with lag stuck in the thousands (found with `py-spy`). All consumer calls now stay on
   the main thread; the writer hands finished offsets back through a queue.
3. **Cache stampede.** At 300 req/s the API managed only 128 req/s with p95 at 11 s, while using a
   third of a core. Each time a popular cache key expired, dozens of requests ran the same
   400 ms query at once and drained the connection pool. Single-flight loading (concurrent misses
   share one query) took it to 500 req/s at p95 22 ms.

## Reproduce

```bash
docker compose up -d && docker compose stop simulator
python loadtest/ingest_benchmark.py --rates 5000 10000 15000 20000 25000 --duration 120

RATE_LIMIT_PER_MIN=100000000 docker compose up -d api   # all k6 traffic comes from one IP
docker run --rm --network host -v "$PWD/loadtest:/scripts" grafana/k6:0.55.0 run \
  -e RPS=500 -e WS_CLIENTS=200 -e DURATION=60s /scripts/k6-api.js
```

