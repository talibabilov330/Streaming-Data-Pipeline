"""One durable checkpoint per partition, owned by a single consumer session."""
from dataclasses import dataclass
from decimal import Decimal

from psycopg import Connection, Cursor

from .dead_letters import insert_dead_letter
from .simulator import PARTITIONS
from .validation import Event, RawRecord, ReplayEnd, ValidationError, classify, sensor_partition
from .windowing import Aggregate, LateEvent, PartitionState, ReplayState, apply_record


@dataclass(frozen=True)
class Checkpoint:
    state: ReplayState = ReplayState()
    offsets: tuple[int, ...] = (0,) * PARTITIONS


def restore(conn: Connection, topic: str) -> Checkpoint:
    """Hold a session lock until disconnect. One schema belongs to one experiment."""
    if not conn.autocommit:
        raise ValueError("Explicit per-record transactions require an autocommit connection")
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(601, hashtext(current_schema()::text))")
        if not cur.fetchone()[0]:
            raise RuntimeError("A consumer already owns this database schema")
        cur.execute("""
            SELECT sensor_id, window_start, window_end, event_count, temperature_sum,
                   closed_at IS NOT NULL
            FROM window_aggregates ORDER BY window_start, sensor_id
        """)
        windows: list[list[Aggregate]] = [[] for _ in range(PARTITIONS)]
        for row in cur:
            windows[sensor_partition(row[0])].append(Aggregate(*row))
        offsets = [0] * PARTITIONS
        parts = [PartitionState()] * PARTITIONS
        cur.execute("""
            SELECT topic, partition_id, next_offset, max_event_time, watermark, replay_complete
            FROM consumer_state
        """)
        for name, p, offset, maximum, watermark, done in cur:
            if name != topic or p not in range(PARTITIONS):
                raise RuntimeError("Database belongs to a different topic or layout")
            offsets[p] = offset
            parts[p] = PartitionState(maximum, watermark, tuple(windows[p]), done)
        if any(windows[p] and not offsets[p] for p in range(PARTITIONS)):
            raise RuntimeError("Aggregates without a partition checkpoint")
    return Checkpoint(ReplayState(tuple(parts)), tuple(offsets))


def _save_windows(cur: Cursor, before: PartitionState, after: PartitionState) -> None:
    old = {(w.sensor_id, w.window_start): w for w in before.windows}
    for window in after.windows:
        if old.get((window.sensor_id, window.window_start)) == window:
            continue
        cur.execute("""
            INSERT INTO window_aggregates
                (sensor_id, window_start, window_end, event_count, temperature_sum, closed_at)
            VALUES (%s, %s, %s, %s, %s, CASE WHEN %s THEN now() END)
            ON CONFLICT (sensor_id, window_start) DO UPDATE SET
                event_count = EXCLUDED.event_count,
                temperature_sum = EXCLUDED.temperature_sum,
                closed_at = EXCLUDED.closed_at
            WHERE window_aggregates.closed_at IS NULL
        """, (window.sensor_id, window.window_start, window.window_end,
              window.event_count, window.temperature_sum, window.closed))
        if cur.rowcount != 1:
            raise RuntimeError("Refusing to modify a previously closed window")


def _apply(cur: Cursor, record: RawRecord, state: ReplayState) -> tuple[ReplayState, str]:
    result = classify(record)
    p = record.partition
    if isinstance(result, Event):
        cur.execute("""
            INSERT INTO processed_events (event_id, topic, partition_id, kafka_offset)
            VALUES (%s, %s, %s, %s) ON CONFLICT DO NOTHING
        """, (str(result.event_id), record.topic, p, record.offset))
        if not cur.rowcount:
            return state, "duplicate"

    candidate, outcome = apply_record(state, p, result)
    if isinstance(outcome, ValidationError):
        insert_dead_letter(cur, record, outcome)
        return candidate, "invalid"
    if isinstance(outcome, LateEvent):
        event = outcome.event
        cur.execute("""
            INSERT INTO late_events (event_id, sensor_id, event_timestamp, temperature, watermark)
            VALUES (%s, %s, %s, %s, %s) ON CONFLICT (event_id) DO NOTHING
        """, (str(event.event_id), event.sensor_id, event.event_timestamp,
              Decimal(str(event.temperature)), outcome.watermark))
        return candidate, "late"
    _save_windows(cur, state.partitions[p], candidate.partitions[p])
    return candidate, "end" if isinstance(outcome, ReplayEnd) else "accepted"


def persist(conn: Connection, checkpoint: Checkpoint, record: RawRecord) -> tuple[Checkpoint, str]:
    """Return only after COMMIT. Discard the session on any error, including uncertain COMMIT."""
    p = record.partition
    expected = checkpoint.offsets[p]
    if record.offset < expected:
        return checkpoint, "redelivery"
    if record.offset != expected:
        raise RuntimeError("Missing Kafka records before current offset")
    offsets = list(checkpoint.offsets)
    offsets[p] = record.offset + 1
    with conn.transaction(), conn.cursor() as cur:
        candidate, kind = _apply(cur, record, checkpoint.state)
        part = candidate.partitions[p]
        cur.execute("""
            INSERT INTO consumer_state
                (topic, partition_id, next_offset, max_event_time, watermark, replay_complete)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (topic, partition_id) DO UPDATE SET
                next_offset = EXCLUDED.next_offset,
                max_event_time = EXCLUDED.max_event_time,
                watermark = EXCLUDED.watermark,
                replay_complete = EXCLUDED.replay_complete
            WHERE consumer_state.next_offset = %s
        """, (record.topic, p, offsets[p], part.max_event_time, part.watermark,
              part.replay_complete, expected))
        if cur.rowcount != 1:
            raise RuntimeError("Stale partition checkpoint")
    return Checkpoint(candidate, tuple(offsets)), kind
