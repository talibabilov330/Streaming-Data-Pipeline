"""Independent hand-computed fixtures without producer or consumer imports."""
import json
from copy import deepcopy
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from scripts import verify
from scripts.verify import Results, Window, compare, recompute

START = datetime(2026, 1, 1, tzinfo=UTC)
KEY = ("sensor-001", START)


def identifier(n: int) -> str:
    return str(UUID(int=n))


def row(n: int, second: int, temperature: object = 11.1, sensor: int = 1) -> dict:
    key = f"sensor-{sensor:03d}"
    payload = {"event_id": identifier(n), "sensor_id": key, "temperature": temperature,
               "event_timestamp": f"2026-01-01T04:00:{second:02d}+04:00"}
    # Intentionally misleading labels must not influence event classification.
    return dict(partition=sensor - 1, key=key, payload=json.dumps(payload), kind="beyond")


def replay(tmp_path: Path, rows: list[dict]) -> Path:
    path = tmp_path / "fixture.jsonl"
    ends = [dict(partition=p, key=None, payload='{"type":"end_of_replay"}', kind="end")
            for p in range(3)]
    path.write_text("".join(json.dumps(r) + "\n" for r in rows + ends), encoding="utf-8")
    return path


@pytest.fixture
def expected(tmp_path: Path) -> Results:
    return recompute(replay(tmp_path, [row(1, 0), row(2, 29, 20.2)]))


def test_exact_matches(expected: Results) -> None:
    reference = Results(windows={KEY: Window(2, Decimal("31.3"), Decimal("15.65"), True)},
                        valid_ids={identifier(1), identifier(2)}, completed={0, 1, 2},
                        offsets={0: 3, 1: 1, 2: 1})
    assert compare(expected, reference) == []


@pytest.mark.parametrize("change", ["Missing window", "Unexpected window", "count", "total",
                                    "average", "closed", "dead_letters", "late_ids", "completed"])
def test_bad_database_result(expected: Results, change: str) -> None:
    from dataclasses import replace

    actual = deepcopy(expected)
    if change == "Missing window":
        actual.windows.clear()
    elif change == "Unexpected window":
        actual.windows["sensor-002", START] = actual.windows[KEY]
    elif change == "dead_letters":
        actual.dead_letters = 3
    elif change == "late_ids":
        actual.late_ids.add(identifier(1))
    elif change == "completed":
        actual.completed.remove(2)
    else:
        bad = {"count": 8, "total": Decimal("31.31"), "average": Decimal("15.64"), "closed": False}
        actual.windows[KEY] = replace(actual.windows[KEY], **{change: bad[change]})
    assert any(change in message for message in compare(expected, actual))


def test_cli_rejects_incorrect_database(tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
                                        capsys: pytest.CaptureFixture) -> None:
    path = replay(tmp_path, [row(1, 0)])
    wrong = recompute(path)
    wrong.windows.clear()
    monkeypatch.setattr("sys.argv", ["verify", "--replay", str(path)])
    monkeypatch.setattr(verify.psycopg, "connect", MagicMock())
    monkeypatch.setattr(verify, "database", lambda *_: wrong)
    assert verify.main() == 1
    assert "Missing window" in capsys.readouterr().out


def test_partition_time_and_duplicates(tmp_path: Path) -> None:
    path = replay(tmp_path, [
        row(1, 39), row(1, 55), row(2, 4), row(3, 40),
        row(4, 29), row(4, 45), row(5, 29, sensor=2), row(6, 30),
    ])
    result = recompute(path)
    assert result == recompute(path)
    assert result.late_ids == {identifier(4)}
    assert result.summary()["accepted"] == 5
    assert result.windows[KEY].count == 1
    assert result.windows["sensor-002", START].count == 1
    assert result.windows["sensor-001", START.replace(second=30)].count == 3


def test_malformed_records_do_not_advance_time(tmp_path: Path) -> None:
    bad = row(1, 59)
    for field, value in [("event_id", "xyz"), ("sensor_id", "sensor-000"),
                         ("event_timestamp", "2026-01-01T00:00:59")]:
        data = json.loads(bad["payload"])
        data[field] = value
        assert recompute(replay(tmp_path, [dict(bad, payload=json.dumps(data))])).dead_letters == 1
    invalid = [dict(bad, payload="{"), dict(bad, payload="{}"), dict(bad, key="sensor-002"),
               dict(bad, partition=1), dict(bad, kind="end"), row(2, 59, True),
               row(3, 59, float("inf")), row(4, 59, float("nan")), row(5, 59, "1")]
    result = recompute(replay(tmp_path, invalid + [row(6, 0)]))
    assert result.dead_letters == len(invalid)
    assert result.windows[KEY].count == 1
    assert not result.late_ids


def test_incomplete_replay_fails_even_with_matching_state(tmp_path: Path) -> None:
    path = replay(tmp_path, [row(1, 1)])
    path.write_text(path.read_text().splitlines()[0] + "\n")
    partial = recompute(path)
    assert not partial.windows[KEY].closed
    assert "lacks markers" in compare(partial, partial)[0]
