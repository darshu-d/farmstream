import random

from farmstream.anomaly import RollingStats, ZScoreDetector
from farmstream.models import Reading


def reading(i, sm=30.0, t=25.0, h=60.0, ph=6.5, sensor="s-1"):
    return Reading(sensor, "farm-1", i, sm, t, h, ph)


def test_rolling_stats_window():
    s = RollingStats(window=3)
    for x in (1, 2, 3, 4):
        s.push(x)
    mean, std = s.mean_std()
    assert len(s) == 3 and mean == 3.0
    assert abs(std - (2 / 3) ** 0.5) < 1e-9


def test_no_alerts_before_min_samples():
    d = ZScoreDetector(window=60, min_samples=20, threshold=4)
    for i in range(19):
        assert d.observe(reading(i, sm=30 + (i % 2))) == []
    # Huge spike but still under min_samples for scoring
    assert d.observe(reading(19, sm=99)) == []


def test_detects_spike():
    rng = random.Random(1)
    d = ZScoreDetector(window=60, min_samples=20, threshold=4)
    for i in range(100):
        assert d.observe(reading(i, sm=30 + rng.gauss(0, 0.5))) == []
    alerts = d.observe(reading(100, sm=45))
    assert len(alerts) == 1 and alerts[0].metric == "soil_moisture" and alerts[0].zscore > 4
    assert d.observe(reading(101, sm=30.2)) == []


def test_level_shift_settles():
    """A permanent change in level alerts briefly, then becomes the new normal."""
    rng = random.Random(2)
    d = ZScoreDetector(window=60, min_samples=20, threshold=6)
    for i in range(100):
        d.observe(reading(i, sm=30 + rng.gauss(0, 0.5)))
    alerts = sum(len(d.observe(reading(100 + i, sm=50 + rng.gauss(0, 0.5)))) for i in range(200))
    assert 1 <= alerts <= 10
    assert d.observe(reading(400, sm=50)) == []


def test_sensors_are_independent():
    d = ZScoreDetector(window=30, min_samples=10, threshold=4)
    for i in range(30):
        d.observe(reading(i, sm=30 + (i % 3) * 0.1, sensor="a"))
        d.observe(reading(i, sm=60 + (i % 3) * 0.1, sensor="b"))
    assert d.observe(reading(31, sm=60, sensor="b")) == []
    assert len(d.observe(reading(31, sm=60, sensor="a"))) == 1


def test_memory_bound():
    d = ZScoreDetector(max_sensors=5)
    for i in range(10):
        d.observe(reading(0, sensor=f"s{i}"))
    assert d.tracked_sensors == 5
