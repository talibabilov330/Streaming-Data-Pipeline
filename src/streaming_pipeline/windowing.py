"""Event-time windows for one isolated replay. No I/O or offset management."""
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext

from .simulator import ALLOWANCE, PARTITIONS, WINDOW
from .validation import Event, ReplayEnd, Result, ValidationError

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
WIDTH = timedelta(seconds=WINDOW)
LAG = timedelta(seconds=ALLOWANCE)


def bounds(timestamp: datetime) -> tuple[datetime, datetime]:
    if timestamp.utcoffset() is None:
        raise ValueError("Window assignment requires an aware timestamp")
    instant = timestamp.astimezone(UTC)
    start = instant - (instant - EPOCH) % WIDTH
    return start, start + WIDTH


@dataclass(frozen=True)
class Aggregate:
    sensor_id: str
    window_start: datetime
    window_end: datetime
    event_count: int
    temperature_sum: Decimal
    closed: bool = False

    @property
    def average_temperature(self) -> Decimal:
        return self.temperature_sum / self.event_count


@dataclass(frozen=True)
class LateEvent:
    event: Event
    partition: int
    window_start: datetime
    window_end: datetime
    watermark: datetime


@dataclass(frozen=True)
class PartitionState:
    max_event_time: datetime | None = None
    watermark: datetime | None = None
    windows: tuple[Aggregate, ...] = ()
    replay_complete: bool = False


@dataclass(frozen=True)
class ReplayState:
    partitions: tuple[PartitionState, ...] = (PartitionState(),) * PARTITIONS

    @property
    def complete(self) -> bool:
        return all(p.replay_complete for p in self.partitions)


def _advance(state: PartitionState, partition: int, event: Event) -> tuple[PartitionState, Aggregate | LateEvent]:
    start, end = bounds(event.event_timestamp)
    if state.watermark is not None and end <= state.watermark:
        return state, LateEvent(event, partition, start, end, state.watermark)

    instant = event.event_timestamp.astimezone(UTC)
    maximum = max(state.max_event_time or instant, instant)
    watermark = maximum - LAG
    windows = {(w.sensor_id, w.window_start): w for w in state.windows}
    key = (event.sensor_id, start)
    previous = windows.get(key, Aggregate(event.sensor_id, start, end, 0, Decimal(0)))
    # Preserve the complete float exponent range plus room for bigint counts.
    with localcontext() as context:
        context.prec = 660
        total = previous.temperature_sum + Decimal(str(event.temperature))
    updated = replace(previous, event_count=previous.event_count + 1, temperature_sum=total)
    windows[key] = updated
    for k, window in windows.items():
        if not window.closed and window.window_end <= watermark:
            windows[k] = replace(window, closed=True)
    return PartitionState(maximum, watermark, tuple(windows.values())), updated


def apply_record(
    state: ReplayState, partition: int, result: Result,
) -> tuple[ReplayState, Aggregate | LateEvent | ValidationError | ReplayEnd]:
    """Return a candidate snapshot and outcome. Call once per unique validated event."""
    if partition not in range(PARTITIONS):
        raise ValueError("Unknown partition")
    current = state.partitions[partition]
    if isinstance(result, ValidationError):
        return state, result
    if isinstance(result, ReplayEnd):
        if result.partition != partition:
            raise ValueError("Completion marker partition mismatch")
        if current.replay_complete:
            return state, result
        final = tuple(w if w.closed else replace(w, closed=True) for w in current.windows)
        updated = replace(current, windows=final, replay_complete=True)
        outcome: ReplayEnd | Aggregate | LateEvent = result
    else:
        if current.replay_complete:
            return state, ValidationError("partition_complete", "Reading after partition completion")
        updated, outcome = _advance(current, partition, result)
        if updated is current:
            return state, outcome
    parts = list(state.partitions)
    parts[partition] = updated
    return ReplayState(tuple(parts)), outcome
