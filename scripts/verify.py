"""Independent, read-only oracle for a single fault-injected JSONL replay."""
import argparse
import json
import math
import os
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal, localcontext
from pathlib import Path
from uuid import UUID

import pandas as pd
import psycopg

PARTITIONS = {0, 1, 2}
AVERAGE_TOLERANCE = Decimal("1e-14")
DEFAULT_FILE = Path("data/replays/replay.jsonl")


@dataclass(frozen=True)
class Window:
    count: int
    total: Decimal
    average: Decimal
    closed: bool


@dataclass
class Results:
    windows: dict[tuple[str, datetime], Window] = field(default_factory=dict)
    valid_ids: set[str] = field(default_factory=set)
    late_ids: set[str] = field(default_factory=set)
    dead_letters: int = 0
    completed: set[int] = field(default_factory=set)
    offsets: dict[int, int] = field(default_factory=dict)

    def summary(self) -> dict:
        return {
            "data_messages": sum(self.offsets.values()) - len(self.completed),
            "valid_unique": len(self.valid_ids),
            "accepted": sum(w.count for w in self.windows.values()),
            "late": len(self.late_ids),
            "dead_letters": self.dead_letters,
            "finalized": sum(w.closed for w in self.windows.values()),
            "open": sum(not w.closed for w in self.windows.values()),
            "completed": sorted(self.completed),
            "temperature_sum": str(sum((w.total for w in self.windows.values()), Decimal(0))),
        }


def unique_fields(pairs: list[tuple]) -> dict:
    obj = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError("duplicate field")
        obj[key] = value
    return obj


def reading(obj: dict, key: str | None, partition: int) -> tuple[str, datetime, str, Decimal]:
    if not isinstance(obj, dict) or obj.get("type") == "end_of_replay":
        raise ValueError("expected reading")
    identifier = obj["event_id"]
    if not isinstance(identifier, str):
        raise ValueError('UUID type')
    uid = str(UUID(identifier))
    if uid != identifier.lower():
        raise ValueError("UUID format")
    sensor = obj["sensor_id"]
    if not re.fullmatch(r"sensor-[0-9]{3,}", sensor) or key != sensor:
        raise ValueError("sensor or key")
    digits = sensor[7:]
    if digits == "000" or (len(digits) > 3 and digits.startswith("0")):
        raise ValueError("sensor number")
    # The digit sum and original number have the same remainder modulo three.
    if (sum(map(int, digits)) - 1) % 3 != partition:
        raise ValueError("routing")
    raw_time = obj["event_timestamp"]
    if not re.fullmatch(
        r"\d{4}-\d\d-\d\d[Tt ]\d\d:\d\d(:\d\d([.,]\d+)?)?"
        r"(Z|[+-]\d\d(:?[0-5]\d)?)", raw_time, re.ASCII
    ):
        raise ValueError("timestamp")
    instant = datetime.fromisoformat(raw_time).astimezone(UTC)
    value = obj["temperature"]
    if type(value) not in (float, int) or not math.isfinite(value):
        raise ValueError("temperature")
    return uid, instant, sensor, Decimal(str(float(value)))


def recompute(path: Path) -> Results:
    result = Results()
    latest: dict[int, datetime] = {}
    accepted = []
    with path.open(encoding="utf-8") as stream:
        for line_no, line in enumerate(stream, 1):
            row = json.loads(line, object_pairs_hook=unique_fields)
            p = row["partition"]
            if type(p) is not int or p not in PARTITIONS or p in result.completed:
                raise ValueError(f"Line {line_no}: unexpected partition or data after end")
            result.offsets[p] = result.offsets.get(p, 0) + 1
            try:
                obj = json.loads(row["payload"], object_pairs_hook=unique_fields)
                # Only this field reconstructs the producer's Kafka marker header.
                if row["kind"] == "end":
                    if obj != {"type": "end_of_replay"} or row["key"] is not None:
                        raise ValueError("malformed marker")
                    result.completed.add(p)
                    continue
                uid, instant, sensor, value = reading(obj, row["key"], p)
            except (KeyError, TypeError, ValueError, AttributeError, OverflowError, RecursionError):
                result.dead_letters += 1
                continue

            if uid in result.valid_ids:
                continue
            result.valid_ids.add(uid)
            start = instant.replace(second=(instant.second // 30) * 30, microsecond=0)
            # end <= previous maximum - 10 seconds, including equality.
            if p in latest and latest[p] - start >= timedelta(seconds=40):
                result.late_ids.add(uid)
                continue
            latest[p] = max(instant, latest.get(p, instant))
            accepted.append((sensor, start, value, p))

    frame = pd.DataFrame(accepted, columns=["sensor", "start", "temperature", "partition"])
    with localcontext() as ctx:
        ctx.prec = 660
        groups = frame.groupby(["sensor", "start"], sort=False).agg(
            count=("temperature", "size"), total=("temperature", "sum"),
            partition=("partition", "first"),
        )
        for key, count, total, p in groups.itertuples(name=None):
            closed = p in result.completed or latest[p] - key[1] >= timedelta(seconds=40)
            result.windows[key] = Window(count, total, total / count, closed)
    return result


def database(conn: psycopg.Connection, topic: str) -> Results:
    result = Results()
    with conn.transaction(), conn.cursor() as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        cur.execute("""
            SELECT sensor_id, window_start, event_count, temperature_sum, average_temperature,
                   closed_at IS NOT NULL FROM window_aggregates
        """)
        for sensor, start, count, total, avg, closed in cur:
            result.windows[sensor, start] = Window(count, total, avg, closed)
        cur.execute("SELECT event_id FROM processed_events WHERE topic = %s", (topic,))
        result.valid_ids = {row[0] for row in cur}
        cur.execute("SELECT event_id FROM late_events")
        result.late_ids = {row[0] for row in cur}
        cur.execute("SELECT count(*) FROM dead_letters WHERE topic = %s", (topic,))
        result.dead_letters = cur.fetchone()[0]
        cur.execute("SELECT partition_id, next_offset, replay_complete FROM consumer_state WHERE topic = %s",
                    (topic,))
        for p, offset, done in cur:
            result.offsets[p] = offset
            if done:
                result.completed.add(p)
    return result


def compare(expected: Results, actual: Results) -> list[str]:
    problems = []
    if expected.completed != PARTITIONS:
        problems.append(f"Replay lacks markers for {sorted(PARTITIONS - expected.completed)}")
    for field_name in ("dead_letters", "completed", "offsets"):
        left, right = getattr(expected, field_name), getattr(actual, field_name)
        if left != right:
            problems.append(f"{field_name}: expected {left}, got {right}")
    expected_totals, actual_totals = expected.summary(), actual.summary()
    for name in ("accepted", "open", "finalized"):
        left, right = expected_totals[name], actual_totals[name]
        if left != right:
            problems.append(f"{name}: expected {left}, got {right}")
    for name in ("valid_ids", "late_ids"):
        left, right = getattr(expected, name), getattr(actual, name)
        if left != right:
            problems.append(f"{name}: missing {sorted(left-right)[:10]}, unexpected {sorted(right-left)[:10]}")
    for key in sorted(expected.windows.keys() | actual.windows.keys()):
        if key not in expected.windows:
            problems.append(f"Unexpected window {key}")
        elif key not in actual.windows:
            problems.append(f"Missing window {key}")
        else:
            a, b = expected.windows[key], actual.windows[key]
            for name in ("count", "total", "closed"):
                if getattr(a, name) != getattr(b, name):
                    problems.append(f"{key} {name}: expected {getattr(a, name)}, got {getattr(b, name)}")
            if not b.average.is_finite() or abs(a.average - b.average) > AVERAGE_TOLERANCE:
                problems.append(f"{key} average: expected {a.average:.20g}, got {b.average}")
    return problems


def verify(path: Path, conn: psycopg.Connection, topic: str) -> dict:
    expected = recompute(path)
    actual = database(conn, topic)
    issues = compare(expected, actual)
    return {"expected": expected.summary(), "postgres": actual.summary(),
            "mismatch_count": len(issues), "examples": issues[:20]}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--replay", type=Path, default=DEFAULT_FILE)
    parser.add_argument("--topic", default=os.getenv("KAFKA_TOPIC", "temperature-readings"))
    args = parser.parse_args()
    with psycopg.connect(autocommit=True) as conn:
        report = verify(args.replay, conn, args.topic)
    print(json.dumps(report, indent=2))
    return int(bool(report["mismatch_count"]))


if __name__ == "__main__":
    raise SystemExit(main())
