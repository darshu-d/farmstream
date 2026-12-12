import orjson
import pytest

from farmstream.models import ValidationError, parse_reading

NOW = 1_765_000_000_000


def payload(**over):
    base = {"sensor_id": "s-1", "farm_id": "farm-1", "ts": NOW, "soil_moisture": 30.5,
            "temperature": 25.0, "humidity": 60, "ph": 6.8}
    base.update(over)
    return orjson.dumps(base)


def test_valid_reading():
    r = parse_reading(payload(), now_ms=NOW)
    assert r.sensor_id == "s-1" and r.humidity == 60.0 and r.ts_ms == NOW


@pytest.mark.parametrize("over", [
    {"soil_moisture": 120},
    {"ph": -1},
    {"temperature": "hot"},
    {"humidity": True},
    {"sensor_id": ""},
    {"farm_id": None},
    {"ts": "2026-01-01"},
    {"ts": NOW + 10 * 60_000},
    {"ts": NOW - 2 * 24 * 3600 * 1000},
])
def test_invalid_readings(over):
    with pytest.raises(ValidationError):
        parse_reading(payload(**over), now_ms=NOW)


def test_bad_json():
    with pytest.raises(ValidationError):
        parse_reading(b"{not json", now_ms=NOW)
    with pytest.raises(ValidationError):
        parse_reading(b"[1,2]", now_ms=NOW)
