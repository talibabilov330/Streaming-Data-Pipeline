"""Deterministic source readings and Kafka replay envelopes."""
import json
import math
import random
from bisect import bisect_left
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Iterator
from uuid import NAMESPACE_URL, uuid5

PARTITIONS = 3
WINDOW = 30
ALLOWANCE = 10


@dataclass(frozen=True)
class Settings:
    sensors: int = 6
    count: int = 600
    start: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    interval: float = 1.0
    seed: int = 42
    late: float = 0.05
    malformed: float = 0.01

    def __post_init__(self) -> None:
        if self.start.utcoffset() != timedelta(0):
            raise ValueError("start must specify UTC")
        if min(self.count, self.sensors) < 1 or not (0.000001 <= self.interval < math.inf):
            raise ValueError("positive counts and at least one microsecond required")
        if not (0 <= self.late <= 1 and 0 <= self.malformed <= 1):
            raise ValueError("rates must be fractions between zero and one")
        if math.ceil(self.late * self.count) + math.ceil(self.malformed * self.count) > self.count:
            raise ValueError("fault quotas exceed event count")


@dataclass(frozen=True)
class Record:
    key: str | None
    partition: int
    payload: str
    kind: str = "normal"


def generate(cfg: Settings) -> list[Record]:
    rng = random.Random(cfg.seed)
    records = []
    for i in range(cfg.count):
        sensor = i % cfg.sensors
        key = f"sensor-{sensor + 1:03d}"
        instant = cfg.start + timedelta(seconds=i * cfg.interval)
        stamp = instant.isoformat().replace("+00:00", "Z")
        cycle = math.sin(2 * math.pi * (instant.timestamp() / 86400 - 0.375))
        value = 21 + sensor % 7 * 0.4 + 2 * cycle + rng.gauss(0, 0.15)
        event = {
            "event_id": str(uuid5(NAMESPACE_URL, f"temperature/{cfg.seed}/{key}/{stamp}")),
            "event_timestamp": stamp,
            "sensor_id": key,
            "temperature": round(value, 2),
        }
        records.append(Record(key, sensor % PARTITIONS, json.dumps(event)))
    return records


def inject(source: list[Record], cfg: Settings) -> list[Record]:
    """Move records behind protected later readings without moving those anchors."""
    rng = random.Random(cfg.seed + 1)
    rows = source.copy()
    indices = list(range(len(rows)))
    rng.shuffle(indices)
    bad = math.ceil(cfg.malformed * len(rows))
    for n, i in enumerate(indices[:bad]):
        row = rows[i]
        if n % 2 == 0:
            rows[i] = replace(row, payload=row.payload[:-1], kind="broken_json")
        else:
            event = json.loads(row.payload)
            del event["temperature"]
            rows[i] = replace(row, payload=json.dumps(event), kind="missing_field")

    valid = indices[bad:]
    by_partition = [sorted(i for i in valid if rows[i].partition == p)
                    for p in range(PARTITIONS)]
    moved: set[int] = set()
    after: dict[int, list[Record]] = {}
    target = math.ceil(cfg.late * len(rows))
    for i in valid:
        if len(moved) == target:
            break
        if i in after:
            continue
        # A full window plus allowance always reaches the closure threshold.
        beyond = len(moved) % 2 == 0
        gap = math.ceil((WINDOW + ALLOWANCE) / cfg.interval) if beyond else 1
        candidates = by_partition[rows[i].partition]
        pos = bisect_left(candidates, i + gap)
        while pos < len(candidates) and candidates[pos] in moved:
            pos += 1
        if pos == len(candidates):
            continue
        anchor = candidates[pos]
        if not beyond and (anchor - i) * cfg.interval > ALLOWANCE:
            continue
        kind = "beyond" if beyond else "within"
        after.setdefault(anchor, []).append(replace(rows[i], kind=kind))
        moved.add(i)
    if len(moved) != target:
        raise ValueError("Cannot schedule requested delays. Increase duration or reduce rates/interval.")

    result = []
    for i, row in enumerate(rows):
        if i not in moved:
            result.append(row)
            result.extend(after.get(i, []))
    for p in range(PARTITIONS):
        result.append(Record(None, p, '{"type":"end_of_replay"}', "end"))
    return result


def save(path: Path, rows: list[Record]) -> None:
    with path.open("w", encoding="utf-8", newline="\n") as output:
        for row in rows:
            output.write(json.dumps(asdict(row), separators=(",", ":")) + "\n")


def read(path: Path) -> Iterator[Record]:
    with path.open(encoding="utf-8") as stream:
        for line in stream:
            yield Record(**json.loads(line))
