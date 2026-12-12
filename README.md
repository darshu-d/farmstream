# FarmStream: Real-Time IoT Streaming Platform

I built this project to learn how real-time data pipelines work at scale. Thousands of virtual farm sensors (soil moisture, temperature, humidity and pH) send readings over MQTT. The readings go through Kafka, get checked for problems, and are stored in TimescaleDB. A live dashboard shows them as they arrive. It grew out of my IoT irrigation projects, where a single Raspberry Pi had to handle every sensor.

![Dashboard](docs/dashboard.png)

## What I did

- Wrote a simulator that runs thousands of virtual sensors, each with its own daily cycle, noise and occasional spikes. A real ESP32 can join by publishing to the same MQTT topic.
- Built a bridge service that moves the MQTT traffic into Kafka, keyed by sensor, so each sensor's readings stay in order.
- Wrote Python consumers that check each reading, flag unusual values with a rolling z-score, and write the data to TimescaleDB in batches. Bad readings go to a separate "dead-letter" topic.
- Made sure no data is lost or saved twice if a consumer crashes. Kafka only marks a batch as done after it is saved, and the database ignores duplicates.
- Built a FastAPI service for history and alerts, with live updates over WebSockets and Redis for caching and rate limiting.
- Made a React dashboard with live charts, a per-farm table and an alerts feed.
- Added Prometheus metrics and a Grafana dashboard, a Docker Compose setup, and Kubernetes files that add more consumers automatically when load goes up.
- Load-tested the whole thing with the simulator and k6.

## Results

All of this ran on one 4-core laptop-sized machine, with the load generator on the same machine.

- The pipeline kept up with **25,000 messages per second**. 99% of readings reached the database within 0.9 seconds. Above that, it started to fall behind.
- **No messages were lost.** At about 20,000 messages per second, 1,199,510 were sent and 1,199,510 were stored. I also killed one consumer halfway through a run, and every message still arrived.
- The API answered **500 requests per second with 200 live dashboard connections open**, and 95% of requests came back within 22 ms.

![Throughput and latency during the load test](docs/loadtest-grafana.png)

Load testing also found three bugs that I had to fix:

1. The anomaly detector flooded out about 670,000 false alerts when a sensor's normal level changed. I changed how it updates its baseline.
2. Consumers froze because two threads were talking to Kafka at the same time. I found it with `py-spy` and moved all Kafka calls to one thread.
3. The API slowed to 11 seconds per request because many requests ran the same slow query at once when the cache expired. Letting them share one query fixed it.

The full numbers and method are in [docs/load-testing.md](docs/load-testing.md), and the design is explained in [docs/architecture.md](docs/architecture.md).

## Tools

Python, MQTT (Mosquitto), Kafka (Redpanda), TimescaleDB (PostgreSQL), FastAPI, WebSockets, Redis, React, TypeScript, Docker, Kubernetes, Prometheus, Grafana, k6

## How to run

You need Docker.

```
docker compose up -d --build
```

Then open:

- http://localhost:8000 for the dashboard
- http://localhost:8000/docs for the API
- http://localhost:3000 for Grafana

To run the tests:

```
pip install -e '.[dev]'
pytest
```

To run the load tests, see [docs/load-testing.md](docs/load-testing.md). To deploy on Kubernetes, build the image and run `kubectl apply -k deploy/`.

## Notes

- The sensor data is simulated. One real ESP32 can be added, but the load-test numbers come from the simulator.
- Everything ran on one machine, so the numbers show what the code can do on modest hardware, not on a real cluster.
- The Kubernetes files pass validation and a dry run against a Kubernetes server, but the load tests were run with Docker Compose.
