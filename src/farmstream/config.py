"""Settings read from environment variables, shared by every service."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass, field


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


@dataclass(frozen=True)
class Settings:
    # MQTT
    mqtt_host: str = field(default_factory=lambda: _env("MQTT_HOST", "localhost"))
    mqtt_port: int = field(default_factory=lambda: _int("MQTT_PORT", 1883))
    mqtt_topic_prefix: str = field(default_factory=lambda: _env("MQTT_TOPIC_PREFIX", "farm"))

    # Kafka / Redpanda
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:9092"))
    topic_raw: str = field(default_factory=lambda: _env("TOPIC_RAW", "sensor.readings.raw"))
    topic_alerts: str = field(default_factory=lambda: _env("TOPIC_ALERTS", "sensor.alerts"))
    topic_dlq: str = field(default_factory=lambda: _env("TOPIC_DLQ", "sensor.readings.dlq"))
    topic_partitions: int = field(default_factory=lambda: _int("TOPIC_PARTITIONS", 12))
    consumer_group: str = field(default_factory=lambda: _env("CONSUMER_GROUP", "farmstream-processor"))

    # TimescaleDB
    database_url: str = field(
        default_factory=lambda: _env("DATABASE_URL", "postgresql://farmstream:farmstream@localhost:5432/farmstream")
    )

    # Redis
    redis_url: str = field(default_factory=lambda: _env("REDIS_URL", "redis://localhost:6379/0"))

    # Processing
    batch_size: int = field(default_factory=lambda: _int("BATCH_SIZE", 2000))
    batch_timeout_s: float = field(default_factory=lambda: _float("BATCH_TIMEOUT_S", 0.2))
    zscore_window: int = field(default_factory=lambda: _int("ZSCORE_WINDOW", 60))
    zscore_min_samples: int = field(default_factory=lambda: _int("ZSCORE_MIN_SAMPLES", 20))
    zscore_threshold: float = field(default_factory=lambda: _float("ZSCORE_THRESHOLD", 6.0))

    # API
    rate_limit_per_min: int = field(default_factory=lambda: _int("RATE_LIMIT_PER_MIN", 600))
    cache_ttl_s: int = field(default_factory=lambda: _int("CACHE_TTL_S", 5))

    metrics_port: int = field(default_factory=lambda: _int("METRICS_PORT", 9100))
    instance_id: str = field(default_factory=lambda: _env("INSTANCE_ID", socket.gethostname()))


def get_settings() -> Settings:
    return Settings()
