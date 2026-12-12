"""Small helpers around confluent-kafka."""

from __future__ import annotations

import logging
import time

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

log = logging.getLogger(__name__)


def ensure_topics(bootstrap: str, topics: dict[str, int], replication: int = 1, retries: int = 30) -> None:
    """Create topics if they are missing. Safe to call from every replica at startup."""
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for attempt in range(retries):
        try:
            existing = set(admin.list_topics(timeout=5).topics)
            break
        except KafkaException as exc:
            log.warning("kafka not ready (%s), retry %d/%d", exc, attempt + 1, retries)
            time.sleep(2)
    else:
        raise RuntimeError(f"could not reach kafka at {bootstrap}")

    missing = [NewTopic(name, num_partitions=parts, replication_factor=replication)
               for name, parts in topics.items() if name not in existing]
    if not missing:
        return
    for name, fut in admin.create_topics(missing).items():
        try:
            fut.result()
            log.info("created topic %s", name)
        except KafkaException as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
