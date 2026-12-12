# Architecture

```mermaid
flowchart LR
    subgraph Edge
        S1[Virtual sensors<br/>simulator] -->|MQTT QoS 0| M
        E[ESP32 / real device] -->|MQTT| M
    end
    M[(Mosquitto<br/>MQTT broker)] -->|"$share/farmstream-bridge/farm/+/sensors/+"| B1[bridge x N]
    B1 -->|"key = sensor_id<br/>lz4, idempotent producer"| K[(Kafka / Redpanda<br/>sensor.readings.raw<br/>12 partitions)]
    K -->|consumer group<br/>farmstream-processor| P[processor x N]
    P -->|invalid| DLQ[(sensor.readings.dlq)]
    P -->|COPY + ON CONFLICT DO NOTHING| T[(TimescaleDB<br/>readings hypertable<br/>readings_1m, farm_readings_1h)]
    P -->|anomalies| A[(sensor.alerts)]
    P -->|per-second sums + alerts<br/>pub/sub| R[(Redis)]
    R --> API[FastAPI x N]
    T --> API
    API -->|REST: history, alerts| UI[React dashboard]
    API -->|WebSocket: live snapshots + alerts| UI
    P & B1 & API -.->|/metrics| PR[Prometheus] --> G[Grafana]
```

## Data flow

1. **Sensors to MQTT.** Each sensor publishes JSON to `farm/{farm_id}/sensors/{sensor_id}`. MQTT is
   the right protocol at the edge: tiny client libraries, works over flaky cellular or LoRa gateways,
   and devices hold one cheap TCP connection.
2. **MQTT to Kafka (bridge).** Bridges join an MQTT *shared subscription*, so the broker spreads
   messages across bridge replicas. Each message goes to Kafka unchanged, keyed by `sensor_id`.
   The producer is idempotent with `acks=all`, so broker retries do not create duplicates. When
   the producer's local buffer fills, the bridge blocks in the MQTT callback, which pushes back on
   the broker instead of growing memory without limit.
3. **Kafka to processors.** Processors are one consumer group. Partitions are spread across
   replicas with the cooperative-sticky assignor, so adding a replica moves only a few partitions
   instead of stopping the whole group.
   - **Validation**: type and range checks per field; rejects go to `sensor.readings.dlq` with
     the error in a header.
   - **Anomaly detection**: rolling z-score over the last 60 readings of each (sensor, metric).
     Because messages are keyed by sensor, one sensor's readings always reach the same
     processor, so in-memory state per sensor is correct.
   - **Storage**: COPY into a temp staging table, then `INSERT ... ON CONFLICT DO NOTHING` into
     the hypertable. Offsets are committed only after the database transaction commits.
   - **Pipelining**: the main thread consumes and scores the next batch while a writer thread
     writes the previous one. Every Kafka consumer call stays on the main thread.
4. **Live push.** Each processor publishes per-farm *sums and counts* for the last second to
   Redis. Each API process holds one Redis subscription, merges snapshots from all processors
   and fans them out to its WebSocket clients. Sending sums rather than averages is what lets
   snapshots from several processors merge correctly.
5. **History.** `readings_1m` is a continuous aggregate with real-time aggregation on, so the
   API reads pre-computed minutes plus the last unmaterialised minute in one query.
   `farm_readings_1h` is built on top of it for week-long views.

## Delivery guarantees

| Hop | Guarantee | How |
| --- | --- | --- |
| Sensor to MQTT | At most once (QoS 0) | Set `--qos 1` on the simulator for at-least-once to the broker |
| Bridge to Kafka | At least once, no duplicates from retries | Idempotent producer, `acks=all`, blocking on full buffer |
| Kafka to TimescaleDB | Effectively once | Commit offsets after the DB commit, primary key `(sensor_id, time)` dedupes replays |
| Alerts | At least once | Written in the same DB transaction as the batch; a replay can re-publish to Redis/Kafka |

## What happens when...

- **A processor crashes.** Its partitions are reassigned after the session timeout (45 s by
  default; on a clean SIGTERM it leaves the group at once). The new owner resumes from the last
  committed offset. Rows from the half-finished batch may be written twice; the primary key drops
  the duplicates. Anomaly state for those sensors restarts empty and warms up over 20 readings.
- **TimescaleDB is down.** The writer retries the same batch every second. The hand-off queue
  fills, the main thread stops consuming, and the backlog waits safely in Kafka. Lag grows and
  shows up in Grafana; when the database returns, processors catch up.
- **A bridge dies.** The broker stops sending it messages. Unacknowledged QoS 0 messages already
  sent to that bridge are lost, which is the QoS 0 trade-off. With QoS 1, the broker redelivers.
- **Traffic spikes.** Kafka absorbs it. The processor HPA adds replicas, up to the partition
  count. KEDA can scale on lag directly (`deploy/k8s/optional/keda-processor.yaml`).

## Scaling to a million devices

At one reading per device per minute, a million devices is about 17,000 messages per second,
which is close to what this stack already sustains on a 4-core laptop. At one reading per
second it is 1,000,000 messages per second, and these change:

- **MQTT**: a clustered broker (EMQX, HiveMQ, VerneMQ) behind a load balancer, or a managed
  service (AWS IoT Core). Mosquitto is a single process.
- **Kafka**: a 3+ broker cluster, replication factor 3, and more partitions (for example 120) so
  that processors can scale out further.
- **Processors**: the Python processor here handles a few thousand messages per second per core.
  At this volume, rewrite the hot path in Go or Rust, or use a stream processor (Flink, Kafka
  Streams), and pre-aggregate before the database.
- **Storage**: TimescaleDB multi-node is gone, so use larger single nodes with compression and
  tiered storage, or shard by farm across several instances. Many deployments store raw data in
  object storage (Parquet) and keep only rollups in the database.
- **Fan-out**: the dashboard gets per-farm aggregates, never raw readings, so WebSocket traffic
  grows with farms and viewers, not with sensors.
