import json
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID

import pytest

from streaming_pipeline.simulator import Settings, generate, inject, read, save


def test_source() -> None:
    source = generate(Settings())
    assert source == generate(Settings())
    assert source != generate(Settings(seed=7))
    ids = set()
    for row in source:
        event = json.loads(row.payload)
        assert set(event) == {"event_id", "event_timestamp", "sensor_id", "temperature"}
        assert event["sensor_id"] == row.key
        assert isinstance(event["temperature"], float)
        assert datetime.fromisoformat(event["event_timestamp"]).utcoffset() == timedelta(0)
        ids.add(UUID(event["event_id"]))
    assert len(ids) == 600


def test_configurable_spacing_and_ids() -> None:
    cfg = Settings(count=4, sensors=2, interval=0.25)
    events = [json.loads(r.payload) for r in generate(cfg)]
    assert len(events) == 4
    assert len({e["sensor_id"] for e in events}) == 2
    assert events[1]["event_timestamp"] == "2026-01-01T00:00:00.250000Z"
    assert events[0]["event_id"] == json.loads(generate(Settings())[0].payload)["event_id"]


def test_reproducible_files(tmp_path: Path) -> None:
    cfg = Settings()
    rows = inject(generate(cfg), cfg)
    assert rows == inject(generate(cfg), cfg)
    other = Settings(seed=9)
    assert rows != inject(generate(other), other)
    path = tmp_path / "replay.jsonl"
    save(path, rows)
    assert list(read(path)) == rows


def test_observed_faults_and_partition_order() -> None:
    cfg = Settings()
    source = generate(cfg)
    routes = {row.key: row.partition for row in source}
    assert set(routes.values()) == {0, 1, 2}
    high = [-1.0] * 3
    counts = Counter()
    for row in inject(source, cfg)[:-3]:
        assert row.key and routes[row.key] == row.partition
        try:
            event = json.loads(row.payload)
        except json.JSONDecodeError:
            counts["broken_json"] += 1
            continue
        if "temperature" not in event:
            counts["missing_field"] += 1
            continue
        p = row.partition
        t = datetime.fromisoformat(event["event_timestamp"]).timestamp()
        if t < high[p]:
            closed = high[p] - 10 >= (t // 30 + 1) * 30
            assert row.kind == ("beyond" if closed else "within")
            if not closed:
                assert high[p] - t <= 10
            counts[row.kind] += 1
        high[p] = max(high[p], t)
    assert counts == {"broken_json": 3, "missing_field": 3, "within": 15, "beyond": 15}


def test_completion_including_empty_partitions() -> None:
    cfg = Settings(count=1, sensors=1, late=0, malformed=0)
    rows = inject(generate(cfg), cfg)
    assert [r.partition for r in rows if r.kind == "end"] == [0, 1, 2]
    assert all(r.key is None and json.loads(r.payload) == {"type": "end_of_replay"}
               for r in rows[-3:])


def test_impossible_delay() -> None:
    cfg = Settings(count=5, malformed=0)
    with pytest.raises(ValueError, match="schedule"):
        inject(generate(cfg), cfg)
