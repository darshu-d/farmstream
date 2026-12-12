"""Sensor reading schema and validation.

Payloads arrive as JSON from MQTT. Validation is hand-rolled rather than done with
pydantic because it runs on every message in the hot path of the processor.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any

import orjson

METRICS = ("soil_moisture", "temperature", "humidity", "ph")

# Physically plausible ranges. Anything outside is a broken sensor or a bad payload,
# and goes to the dead-letter topic instead of the database.
RANGES: dict[str, tuple[float, float]] = {
    "soil_moisture": (0.0, 100.0),  # volumetric water content, %
    "temperature": (-40.0, 70.0),  # degrees C
    "humidity": (0.0, 100.0),  # relative humidity, %
    "ph": (0.0, 14.0),
}

MAX_FUTURE_SKEW_MS = 60_000
MAX_AGE_MS = 24 * 3600 * 1000


class ValidationError(ValueError):
    pass


@dataclass(slots=True)
class Reading:
    sensor_id: str
    farm_id: str
    ts_ms: int
    soil_moisture: float
    temperature: float
    humidity: float
    ph: float

    def values(self) -> dict[str, float]:
        return {m: getattr(self, m) for m in METRICS}

    def to_dict(self) -> dict[str, Any]:
        return {
            "sensor_id": self.sensor_id,
            "farm_id": self.farm_id,
            "ts": self.ts_ms,
            **self.values(),
        }


def parse_reading(raw: bytes | str, now_ms: int | None = None) -> Reading:
    """Parse and validate one JSON payload. Raises ValidationError on any problem."""
    try:
        data = orjson.loads(raw)
    except orjson.JSONDecodeError as exc:
        raise ValidationError(f"invalid json: {exc}") from exc
    if not isinstance(data, dict):
        raise ValidationError("payload must be a JSON object")

    sensor_id = data.get("sensor_id")
    farm_id = data.get("farm_id")
    if not isinstance(sensor_id, str) or not sensor_id or len(sensor_id) > 64:
        raise ValidationError("sensor_id must be a non-empty string up to 64 chars")
    if not isinstance(farm_id, str) or not farm_id or len(farm_id) > 64:
        raise ValidationError("farm_id must be a non-empty string up to 64 chars")

    ts = data.get("ts")
    if not isinstance(ts, int) or isinstance(ts, bool):
        raise ValidationError("ts must be an integer epoch in milliseconds")
    now = now_ms if now_ms is not None else int(time.time() * 1000)
    if ts > now + MAX_FUTURE_SKEW_MS:
        raise ValidationError("ts is in the future")
    if ts < now - MAX_AGE_MS:
        raise ValidationError("ts is older than 24h")

    values: dict[str, float] = {}
    for metric in METRICS:
        v = data.get(metric)
        if not isinstance(v, (int, float)) or isinstance(v, bool):
            raise ValidationError(f"{metric} must be a number")
        lo, hi = RANGES[metric]
        if not (lo <= v <= hi):
            raise ValidationError(f"{metric}={v} outside [{lo}, {hi}]")
        values[metric] = float(v)

    return Reading(sensor_id=sensor_id, farm_id=farm_id, ts_ms=ts, **values)
