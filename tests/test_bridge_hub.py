from farmstream.api.hub import merge_snapshots
from farmstream.bridge import sensor_id_from_topic


def test_topic_parsing():
    assert sensor_id_from_topic("farm/farm-001/sensors/s-000123") == "s-000123"
    assert sensor_id_from_topic("farm/farm-001/other/s-1") is None
    assert sensor_id_from_topic("farm/x") is None


def test_merge_snapshots_weights_by_count():
    a = {"worker": "a", "count": 10, "window_s": 1.0,
         "farms": {"f1": {"n": 2, "soil_moisture": 60, "temperature": 50, "humidity": 100, "ph": 13}}}
    b = {"worker": "b", "count": 30, "window_s": 1.0,
         "farms": {"f1": {"n": 2, "soil_moisture": 20, "temperature": 50, "humidity": 100, "ph": 13},
                   "f2": {"n": 1, "soil_moisture": 10, "temperature": 20, "humidity": 50, "ph": 7}}}
    out = merge_snapshots([a, b])
    assert out["msgs_per_sec"] == 40
    assert out["farms"]["f1"]["soil_moisture"] == 20.0  # (60 + 20) / 4
    assert out["farms"]["f1"]["n"] == 4
    only = merge_snapshots([a, b], farm_id="f2")
    assert list(only["farms"]) == ["f2"]
