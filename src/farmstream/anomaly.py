"""Streaming anomaly detection with a rolling z-score.

Each (sensor, metric) pair keeps a fixed-size window of recent values with a running
sum and sum of squares, so updating and scoring are O(1) per reading.

Kafka messages are keyed by sensor_id, so all readings for one sensor land on the same
partition and therefore the same consumer. That is what makes per-sensor state in a
single process correct. After a rebalance the new owner starts with an empty window
and stays quiet until it has `min_samples` values again.
"""

from __future__ import annotations

import math
from collections import deque
from dataclasses import dataclass

from .models import METRICS, Reading


@dataclass(slots=True)
class Anomaly:
    sensor_id: str
    farm_id: str
    ts_ms: int
    metric: str
    value: float
    mean: float
    std: float
    zscore: float

    def to_dict(self) -> dict:
        return {
            "sensor_id": self.sensor_id,
            "farm_id": self.farm_id,
            "ts": self.ts_ms,
            "metric": self.metric,
            "value": round(self.value, 3),
            "mean": round(self.mean, 3),
            "std": round(self.std, 3),
            "zscore": round(self.zscore, 2),
        }


class RollingStats:
    __slots__ = ("window", "values", "total", "total_sq")

    def __init__(self, window: int) -> None:
        self.window = window
        self.values: deque[float] = deque()
        self.total = 0.0
        self.total_sq = 0.0

    def __len__(self) -> int:
        return len(self.values)

    def mean_std(self) -> tuple[float, float]:
        n = len(self.values)
        if n == 0:
            return 0.0, 0.0
        mean = self.total / n
        var = max(self.total_sq / n - mean * mean, 0.0)
        return mean, math.sqrt(var)

    def push(self, x: float) -> None:
        self.values.append(x)
        self.total += x
        self.total_sq += x * x
        if len(self.values) > self.window:
            old = self.values.popleft()
            self.total -= old
            self.total_sq -= old * old


class ZScoreDetector:
    def __init__(self, window: int = 60, min_samples: int = 20, threshold: float = 6.0,
                 min_std: float = 1e-3, max_sensors: int = 200_000) -> None:
        self.window = window
        self.min_samples = min_samples
        self.threshold = threshold
        self.min_std = min_std
        self.max_sensors = max_sensors
        self._state: dict[str, dict[str, RollingStats]] = {}

    @property
    def tracked_sensors(self) -> int:
        return len(self._state)

    def reset(self) -> None:
        self._state.clear()

    def observe(self, r: Reading) -> list[Anomaly]:
        """Score a reading against its history, then add it to the history.

        The reading is scored before it is added, so a spike cannot dampen its own score.
        Anomalous values are still added to the window afterwards. Leaving them out looks
        tempting (it keeps the baseline clean), but then a genuine level shift, such as
        irrigation switching on or a sensor being re-calibrated, would never be absorbed
        and the sensor would alert on every reading forever. With them in, a one-off spike
        raises one alert, and a lasting shift alerts for a few readings and then settles.
        """
        per_metric = self._state.get(r.sensor_id)
        if per_metric is None:
            if len(self._state) >= self.max_sensors:
                # Bound memory: drop the oldest-inserted sensor (dicts keep insertion order).
                self._state.pop(next(iter(self._state)))
            per_metric = {m: RollingStats(self.window) for m in METRICS}
            self._state[r.sensor_id] = per_metric

        found: list[Anomaly] = []
        for metric in METRICS:
            x = getattr(r, metric)
            stats = per_metric[metric]
            if len(stats) >= self.min_samples:
                mean, std = stats.mean_std()
                std = max(std, self.min_std)
                z = (x - mean) / std
                if abs(z) >= self.threshold:
                    found.append(Anomaly(r.sensor_id, r.farm_id, r.ts_ms, metric, x, mean, std, z))
            stats.push(x)
        return found
