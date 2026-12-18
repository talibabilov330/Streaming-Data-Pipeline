from dataclasses import replace
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

from streaming_pipeline.validation import Event, ReplayEnd, ValidationError
from streaming_pipeline.windowing import (
    Aggregate, LateEvent, PartitionState, ReplayState, apply_record, bounds,
)

BASE = datetime(2026, 1, 1, tzinfo=UTC)


def at(seconds: float) -> datetime:
    return BASE + timedelta(seconds=seconds)


def reading(seconds: float, value: float = 20, sensor: int = 1) -> Event:
    return Event(UUID(int=int(seconds * 1_000_000) + sensor), at(seconds),
                 f"sensor-{sensor:03d}", value)


@pytest.mark.parametrize("seconds,start", [
    (-0.000001, -30), (0, 0), (29.999999, 0), (30, 30), (60, 60),
])
def test_half_open(seconds: float, start: int) -> None:
    stamp = at(seconds).astimezone(timezone(timedelta(hours=4)))
    assert bounds(stamp) == (at(start), at(start + 30))


def test_before_epoch_and_naive() -> None:
    assert bounds(datetime(1969, 12, 31, 23, 59, 59, tzinfo=UTC))[0].second == 30
    with pytest.raises(ValueError):
        bounds(datetime(2026, 1, 1))


def test_manual_totals_and_independent_sensors() -> None:
    state = ReplayState()
    for event in [reading(0, 19.1), reading(8, -2.5, 4), reading(29, 20.2),
                  reading(30, 25), reading(35, 23), reading(28, 20.1)]:
        state, result = apply_record(state, 0, event)
        assert isinstance(result, Aggregate)
    first, other, second = state.partitions[0].windows
    assert first == Aggregate("sensor-001", at(0), at(30), 3, Decimal("59.4"))
    assert first.average_temperature == Decimal("19.8")
    assert other == Aggregate("sensor-004", at(0), at(30), 1, Decimal("-2.5"))
    assert second == Aggregate("sensor-001", at(30), at(60), 2, Decimal("48"))
    assert second.average_temperature == 24


def test_partition_progress_and_exact_closure() -> None:
    state, _ = apply_record(ReplayState(), 1, reading(1, sensor=2))
    untouched = state.partitions[1]
    for seconds, mark in [(2, -8), (39.999999, 29.999999), (4, 29.999999), (40, 30)]:
        state, result = apply_record(state, 0, reading(seconds))
        assert isinstance(result, Aggregate)
        assert state.partitions[0].watermark == at(mark)
        assert state.partitions[0].windows[0].closed == (seconds == 40)
        assert state.partitions[1] == untouched
    for event in (reading(29), reading(25, sensor=4)):
        unchanged, late = apply_record(state, 0, event)
        assert late == LateEvent(event, 0, at(0), at(30), at(30))
        assert unchanged is state
    assert state.partitions[0].windows[0].event_count == 2
    state, accepted = apply_record(state, 1, reading(3, sensor=2))
    assert isinstance(accepted, Aggregate) and accepted.event_count == 2


def test_invalid_and_completion() -> None:
    initial, _ = apply_record(ReplayState(), 0, reading(5))
    error = ValidationError("invalid_json", "broken")
    assert apply_record(initial, 0, error) == (initial, error)
    state, _ = apply_record(initial, 0, ReplayEnd(0))
    assert state.partitions[0].windows[0].closed
    assert not initial.partitions[0].windows[0].closed
    assert state.partitions[0].watermark == at(-5)
    assert state.partitions[1:] == initial.partitions[1:]
    assert apply_record(state, 0, ReplayEnd(0)) == (state, ReplayEnd(0))
    unchanged, outcome = apply_record(state, 0, reading(100))
    assert unchanged is state and isinstance(outcome, ValidationError)
    assert outcome.code == "partition_complete"
    with pytest.raises(ValueError):
        apply_record(state, 1, ReplayEnd(2))
    state, _ = apply_record(state, 1, ReplayEnd(1))
    assert not state.complete
    assert state.partitions[1] == PartitionState(replay_complete=True)
    state, _ = apply_record(state, 2, ReplayEnd(2))
    assert state.complete


def test_restore_from_fields() -> None:
    snapshot = ReplayState()
    for seconds in (0, 40):
        snapshot, _ = apply_record(snapshot, 0, reading(seconds))
    snapshot, _ = apply_record(snapshot, 2, ReplayEnd(2))
    restored = ReplayState(tuple(
        PartitionState(p.max_event_time, p.watermark, tuple(replace(w) for w in p.windows),
                       p.replay_complete) for p in snapshot.partitions
    ))
    for event in (reading(20), reading(35), reading(80), ReplayEnd(0)):
        snapshot, expected = apply_record(snapshot, 0, event)
        restored, actual = apply_record(restored, 0, event)
        assert (restored, actual) == (snapshot, expected)
