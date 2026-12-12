"""MQTT -> Kafka bridge.

Subscribes to every sensor topic and forwards each payload unchanged to Kafka, keyed by
sensor_id so one sensor's readings always go to the same partition (ordering per sensor,
and sticky anomaly state in the processor).

Several bridge replicas can run at once. They join an MQTT shared subscription
($share/<group>/...), so the broker load-balances messages between them instead of
every replica receiving every message.

The bridge does no parsing beyond the topic. Validation happens in the processor, where
bad messages can be sent to a dead-letter topic and inspected later.
"""

from __future__ import annotations

import logging
import signal
import threading
import time
import uuid

import paho.mqtt.client as mqtt
from confluent_kafka import Producer
from prometheus_client import Counter, Gauge, start_http_server

from .config import get_settings
from .kafka_util import ensure_topics
from .logging_setup import setup_logging

log = logging.getLogger("farmstream.bridge")

MQTT_RECEIVED = Counter("bridge_mqtt_messages_total", "Messages received from MQTT")
KAFKA_PRODUCED = Counter("bridge_kafka_messages_total", "Messages acknowledged by Kafka")
KAFKA_ERRORS = Counter("bridge_kafka_errors_total", "Messages Kafka failed to accept")
BAD_TOPIC = Counter("bridge_bad_topic_total", "MQTT messages on an unexpected topic")
PRODUCER_QUEUE = Gauge("bridge_producer_queue_length", "Messages waiting in the producer buffer")


def sensor_id_from_topic(topic: str) -> str | None:
    # {prefix}/{farm_id}/sensors/{sensor_id}
    parts = topic.split("/")
    if len(parts) == 4 and parts[2] == "sensors" and parts[3]:
        return parts[3]
    return None


class Bridge:
    def __init__(self) -> None:
        self.s = get_settings()
        self.stop = threading.Event()
        self.producer = Producer({
            "bootstrap.servers": self.s.kafka_bootstrap,
            "client.id": f"bridge-{self.s.instance_id}",
            "linger.ms": 10,
            "batch.size": 256 * 1024,
            "compression.type": "lz4",
            "acks": "all",
            "enable.idempotence": True,
            "queue.buffering.max.messages": 500_000,
        })
        self.client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=f"bridge-{self.s.instance_id}-{uuid.uuid4().hex[:6]}",
        )
        self.client.on_connect = self._on_connect
        self.client.on_message = self._on_message
        self.client.on_disconnect = self._on_disconnect
        self.client.reconnect_delay_set(min_delay=1, max_delay=10)

    def _on_connect(self, client, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            log.error("mqtt connect failed: %s", reason_code)
            return
        topic = f"$share/farmstream-bridge/{self.s.mqtt_topic_prefix}/+/sensors/+"
        client.subscribe(topic, qos=0)
        log.info("connected to mqtt, subscribed to %s", topic)

    def _on_disconnect(self, client, userdata, flags, reason_code, properties):
        log.warning("mqtt disconnected: %s", reason_code)

    def _delivery(self, err, msg):
        if err is not None:
            KAFKA_ERRORS.inc()
            log.warning("kafka delivery failed: %s", err)
        else:
            KAFKA_PRODUCED.inc()

    def _on_message(self, client, userdata, msg: mqtt.MQTTMessage):
        MQTT_RECEIVED.inc()
        key = sensor_id_from_topic(msg.topic)
        if key is None:
            BAD_TOPIC.inc()
            return
        while True:
            try:
                self.producer.produce(self.s.topic_raw, value=msg.payload, key=key, on_delivery=self._delivery)
                break
            except BufferError:
                # Local buffer full: let librdkafka drain, which also back-pressures MQTT.
                self.producer.poll(0.05)
        self.producer.poll(0)

    def _poll_loop(self):
        while not self.stop.is_set():
            self.producer.poll(0.1)
            PRODUCER_QUEUE.set(len(self.producer))

    def run(self) -> None:
        ensure_topics(self.s.kafka_bootstrap, {
            self.s.topic_raw: self.s.topic_partitions,
            self.s.topic_alerts: 3,
            self.s.topic_dlq: 3,
        })
        start_http_server(self.s.metrics_port)
        threading.Thread(target=self._poll_loop, daemon=True).start()
        for attempt in range(30):
            try:
                self.client.connect(self.s.mqtt_host, self.s.mqtt_port, keepalive=30)
                break
            except OSError as exc:
                log.warning("mqtt not ready (%s), retry %d", exc, attempt + 1)
                time.sleep(2)
        self.client.loop_start()
        log.info("bridge running: mqtt %s:%s -> kafka %s topic %s", self.s.mqtt_host, self.s.mqtt_port,
                 self.s.kafka_bootstrap, self.s.topic_raw)
        self.stop.wait()
        log.info("shutting down, flushing producer")
        self.client.loop_stop()
        self.client.disconnect()
        self.producer.flush(10)


def main() -> None:
    setup_logging()
    bridge = Bridge()
    signal.signal(signal.SIGTERM, lambda *_: bridge.stop.set())
    signal.signal(signal.SIGINT, lambda *_: bridge.stop.set())
    bridge.run()


if __name__ == "__main__":
    main()
