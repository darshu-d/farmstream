"""Stream processor: Kafka -> validate -> anomaly detection -> TimescaleDB.

Delivery is at-least-once. Offsets are committed only after a batch is durably in
TimescaleDB. If a processor crashes mid-batch, Kafka redelivers the batch to whichever
consumer owns the partition next. Duplicate rows are absorbed by the (sensor_id, time)
primary key: the batch is COPYed into a staging table and moved over with
INSERT ... ON CONFLICT DO NOTHING, so a replay is idempotent.

Inside one replica, consuming and writing are pipelined: the main thread polls Kafka,
validates and scores readings while a writer thread commits the previous batch to the
database. When the writer finishes a batch it hands the batch's offsets back, and the
main thread commits them to Kafka. All Kafka consumer calls stay on the main thread:
in testing, a commit from the writer thread blocked behind a poll on the main thread.
The hand-off queue holds at most two batches, which bounds memory and gives natural
back-pressure when the database is slow.

Scale out by running more replicas in the same consumer group, up to the number of
partitions of the raw topic.
"""

from __future__ import annotations

import logging
import queue
import signal
import threading
import time
from collections import defaultdict
from datetime import UTC, datetime

import orjson
import psycopg
import redis
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from .anomaly import Anomaly, ZScoreDetector
from .config import get_settings
from .kafka_util import ensure_topics
from .logging_setup import setup_logging
from .models import METRICS, Reading, ValidationError, parse_reading

log = logging.getLogger("farmstream.processor")

CONSUMED = Counter("processor_messages_consumed_total", "Messages read from Kafka")
STORED = Counter("processor_readings_stored_total", "Readings written to TimescaleDB")
INVALID = Counter("processor_invalid_total", "Messages rejected by validation (sent to DLQ)")
ALERTS = Counter("processor_alerts_total", "Anomalies detected", ["metric"])
DB_ERRORS = Counter("processor_db_errors_total", "Failed database writes (batch retried)")
BATCH_SECONDS = Histogram("processor_batch_write_seconds", "Time to write one batch to TimescaleDB",
                          buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5))
BATCH_SIZE = Histogram("processor_batch_size", "Readings per batch",
                       buckets=(1, 10, 50, 100, 250, 500, 1000, 2000, 5000))
E2E_LATENCY = Histogram("processor_end_to_end_latency_seconds",
                        "Sensor timestamp to row committed in TimescaleDB",
                        buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30))
LAG = Gauge("processor_consumer_lag", "Messages behind the head of the partition", ["partition"])
LAG_TOTAL = Gauge("processor_consumer_lag_total", "Total messages behind across assigned partitions")
ASSIGNED = Gauge("processor_assigned_partitions", "Partitions assigned to this consumer")
TRACKED = Gauge("processor_tracked_sensors", "Sensors with anomaly state in memory")

STAGING_DDL = """
CREATE TEMP TABLE IF NOT EXISTS staging_readings (
    time timestamptz, sensor_id text, farm_id text,
    soil_moisture real, temperature real, humidity real, ph real
) ON COMMIT DELETE ROWS
"""
MOVE_SQL = """
INSERT INTO readings (time, sensor_id, farm_id, soil_moisture, temperature, humidity, ph)
SELECT time, sensor_id, farm_id, soil_moisture, temperature, humidity, ph FROM staging_readings
ON CONFLICT (sensor_id, time) DO NOTHING
"""
ALERT_SQL = """
INSERT INTO alerts (time, sensor_id, farm_id, metric, value, mean, std, zscore)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
"""
LIVE_CHANNEL = "farmstream:live"
ALERT_CHANNEL = "farmstream:alerts"


def _ts(ms: int) -> datetime:
    return datetime.fromtimestamp(ms / 1000, tz=UTC)


class LiveAggregator:
    """Per-farm sums for the last second, published to Redis for the WebSocket hub.

    Sums and counts (not averages) are published so the API can merge snapshots from
    several processor replicas correctly.
    """

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.count = 0
        self.farms: dict[str, dict[str, float]] = defaultdict(lambda: dict.fromkeys(("n", *METRICS), 0.0))
        self.started = time.time()

    def add(self, r: Reading) -> None:
        f = self.farms[r.farm_id]
        f["n"] += 1
        for m in METRICS:
            f[m] += getattr(r, m)
        self.count += 1

    def snapshot(self, worker: str) -> dict:
        now = time.time()
        return {
            "worker": worker,
            "ts": int(now * 1000),
            "window_s": round(now - self.started, 3),
            "count": self.count,
            "farms": {k: {m: round(v, 3) for m, v in f.items()} for k, f in self.farms.items()},
        }


class Processor:
    def __init__(self) -> None:
        self.s = get_settings()
        self.stop = threading.Event()
        self.detector = ZScoreDetector(self.s.zscore_window, self.s.zscore_min_samples, self.s.zscore_threshold)
        self.live = LiveAggregator()
        self.consumer = Consumer({
            "bootstrap.servers": self.s.kafka_bootstrap,
            "group.id": self.s.consumer_group,
            "client.id": f"processor-{self.s.instance_id}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "partition.assignment.strategy": "cooperative-sticky",
            "fetch.min.bytes": 64 * 1024,
            "fetch.wait.max.ms": 100,
            "max.poll.interval.ms": 300_000,
        })
        self.producer = Producer({
            "bootstrap.servers": self.s.kafka_bootstrap,
            "client.id": f"processor-{self.s.instance_id}",
            "linger.ms": 20,
            "compression.type": "lz4",
        })
        self.redis = redis.Redis.from_url(self.s.redis_url, socket_timeout=1, socket_connect_timeout=2)
        self.db: psycopg.Connection | None = None
        self.batches: queue.Queue = queue.Queue(maxsize=2)
        self.done_offsets: queue.Queue = queue.Queue()
        self._next_lag_check = 0.0

    # -- database ---------------------------------------------------------
    def _connect_db(self) -> psycopg.Connection:
        while not self.stop.is_set():
            try:
                conn = psycopg.connect(self.s.database_url, autocommit=False)
                conn.execute(STAGING_DDL)
                conn.commit()
                log.info("connected to timescaledb")
                return conn
            except psycopg.OperationalError as exc:
                log.warning("timescaledb not ready: %s", exc)
                time.sleep(2)
        raise SystemExit(0)

    def _write_batch(self, readings: list[Reading], anomalies: list[Anomaly]) -> None:
        while True:
            if self.db is None or self.db.closed:
                self.db = self._connect_db()
            t0 = time.perf_counter()
            try:
                with self.db.cursor() as cur:
                    with cur.copy("COPY staging_readings FROM STDIN") as copy:
                        for r in readings:
                            copy.write_row((_ts(r.ts_ms), r.sensor_id, r.farm_id, r.soil_moisture,
                                            r.temperature, r.humidity, r.ph))
                    cur.execute(MOVE_SQL)
                    if anomalies:
                        cur.executemany(ALERT_SQL, [
                            (_ts(a.ts_ms), a.sensor_id, a.farm_id, a.metric, a.value, a.mean, a.std, a.zscore)
                            for a in anomalies
                        ])
                self.db.commit()
                BATCH_SECONDS.observe(time.perf_counter() - t0)
                return
            except psycopg.Error as exc:
                DB_ERRORS.inc()
                log.error("batch write failed, retrying: %s", exc)
                try:
                    self.db.rollback()
                except psycopg.Error:
                    self.db.close()
                if self.stop.wait(1):
                    raise SystemExit(0) from exc

    # -- kafka ------------------------------------------------------------
    def _on_assign(self, consumer, partitions):
        log.info("assigned partitions %s", [p.partition for p in partitions])
        # A sensor's history may now live elsewhere; start fresh rather than score against stale state.
        self.detector.reset()

    def _on_revoke(self, consumer, partitions):
        log.info("revoked partitions %s", [p.partition for p in partitions])
        # Finish writing and committing in-flight batches before the partitions move,
        # so the next owner starts from an up-to-date committed offset.
        self.batches.join()
        self._commit_done(asynchronous=False)
        for p in partitions:
            try:
                LAG.remove(str(p.partition))
            except KeyError:
                pass

    def _check_lag(self) -> None:
        now = time.monotonic()
        if now < self._next_lag_check:
            return
        self._next_lag_check = now + 5
        try:
            assignment = self.consumer.assignment()
            ASSIGNED.set(len(assignment))
            TRACKED.set(self.detector.tracked_sensors)
            if not assignment:
                LAG_TOTAL.set(0)
                return
            total = 0
            for tp in self.consumer.position(assignment):
                lo, hi = self.consumer.get_watermark_offsets(TopicPartition(tp.topic, tp.partition),
                                                             timeout=1, cached=False)
                pos = tp.offset if tp.offset >= 0 else lo
                lag = max(hi - pos, 0)
                LAG.labels(str(tp.partition)).set(lag)
                total += lag
            LAG_TOTAL.set(total)
        except Exception as exc:  # metrics must never kill the processor
            log.debug("lag check failed: %s", exc)

    def _commit_done(self, asynchronous: bool = True) -> None:
        merged: dict[tuple[str, int], int] = {}
        while True:
            try:
                offsets = self.done_offsets.get_nowait()
            except queue.Empty:
                break
            for key, off in offsets.items():
                merged[key] = max(off, merged.get(key, 0))
        if merged:
            try:
                self.consumer.commit(offsets=[TopicPartition(t, p, o) for (t, p), o in merged.items()],
                                     asynchronous=asynchronous)
            except Exception as exc:
                # Not fatal: the batch is already in the database, and a replay is deduplicated.
                log.warning("offset commit failed: %s", exc)

    def _publish_live(self, force: bool = False) -> None:
        if not force and time.time() - self.live.started < 1.0:
            return
        snap = self.live.snapshot(self.s.instance_id)
        self.live.reset()
        try:
            self.redis.publish(LIVE_CHANNEL, orjson.dumps(snap))
        except redis.RedisError as exc:
            log.debug("redis publish failed: %s", exc)

    def run(self) -> None:
        ensure_topics(self.s.kafka_bootstrap, {
            self.s.topic_raw: self.s.topic_partitions,
            self.s.topic_alerts: 3,
            self.s.topic_dlq: 3,
        })
        start_http_server(self.s.metrics_port)
        self.db = self._connect_db()
        self.consumer.subscribe([self.s.topic_raw], on_assign=self._on_assign, on_revoke=self._on_revoke)
        writer = threading.Thread(target=self._writer_loop, daemon=True)
        writer.start()
        log.info("processor running, group=%s topic=%s", self.s.consumer_group, self.s.topic_raw)

        try:
            while not self.stop.is_set():
                msgs = self.consumer.consume(num_messages=self.s.batch_size, timeout=self.s.batch_timeout_s)
                if msgs:
                    self._handle(msgs)
                self._commit_done()
                self._check_lag()
                self.producer.poll(0)
        finally:
            log.info("shutting down, draining writer")
            self.batches.put(None)
            writer.join(timeout=30)
            self._commit_done(asynchronous=False)
            self.consumer.close()  # uncommitted work is redelivered to the next owner
            self.producer.flush(5)
            if self.db is not None:
                self.db.close()

    def _writer_loop(self) -> None:
        while True:
            try:
                item = self.batches.get(timeout=1.0)
            except queue.Empty:
                self._publish_live()
                continue
            try:
                if item is None:
                    return
                readings, anomalies, offsets = item
                self._write_and_commit(readings, anomalies, offsets)
                self._publish_live()
            finally:
                self.batches.task_done()

    def _handle(self, msgs) -> None:
        readings: dict[tuple[str, int], Reading] = {}
        anomalies: list[Anomaly] = []
        offsets: dict[tuple[str, int], int] = {}
        now_ms = int(time.time() * 1000)
        for msg in msgs:
            err = msg.error()
            if err is not None:
                if err.code() != KafkaError._PARTITION_EOF:  # noqa: SLF001
                    log.warning("consumer error: %s", err)
                continue
            CONSUMED.inc()
            offsets[(msg.topic(), msg.partition())] = msg.offset() + 1
            try:
                r = parse_reading(msg.value(), now_ms)
            except ValidationError as exc:
                INVALID.inc()
                self.producer.produce(self.s.topic_dlq, value=msg.value(), key=msg.key(),
                                      headers={"error": str(exc).encode()})
                continue
            # The same sensor+timestamp twice in one batch would hit the primary key twice in
            # one INSERT, so keep the last copy.
            readings[(r.sensor_id, r.ts_ms)] = r
            anomalies.extend(self.detector.observe(r))
        if offsets:
            self.batches.put((list(readings.values()), anomalies, offsets))

    def _write_and_commit(self, readings: list[Reading], anomalies: list[Anomaly],
                          offsets: dict[tuple[str, int], int]) -> None:
        if readings or anomalies:
            self._write_batch(readings, anomalies)

        # Durable in the database: now it is safe to move the committed offsets forward.
        self.done_offsets.put(offsets)

        done = time.time()
        STORED.inc(len(readings))
        BATCH_SIZE.observe(len(readings))
        for r in readings:
            self.live.add(r)
            E2E_LATENCY.observe(max(done - r.ts_ms / 1000, 0))
        for a in anomalies:
            ALERTS.labels(a.metric).inc()
            payload = orjson.dumps(a.to_dict())
            self.producer.produce(self.s.topic_alerts, value=payload, key=a.sensor_id.encode())
            try:
                self.redis.publish(ALERT_CHANNEL, payload)
            except redis.RedisError as exc:
                log.debug("redis publish failed: %s", exc)


def main() -> None:
    setup_logging()
    proc = Processor()
    signal.signal(signal.SIGTERM, lambda *_: proc.stop.set())
    signal.signal(signal.SIGINT, lambda *_: proc.stop.set())
    proc.run()


if __name__ == "__main__":
    main()
