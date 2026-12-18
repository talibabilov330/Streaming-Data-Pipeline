"""Opt-in process-level recovery checks. Only unique test topics and schemas are written."""
import json
import os
import subprocess
import sys
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from confluent_kafka import Consumer, TopicPartition
from psycopg import sql

from streaming_pipeline.consumer import process
from streaming_pipeline.persistence import persist, restore
from streaming_pipeline.producer import initialize, publish
from streaming_pipeline.simulator import Record, read, save
from streaming_pipeline.validation import RawRecord

pytestmark = pytest.mark.skipif(os.getenv("CHECK_RECOVERY") != "1", reason="requires Kafka and PostgreSQL")
BROKER = "kafka:29092"
REPLAY = Path("data/replays/replay.jsonl")
MIGRATION = Path("db/migrations/001_initial.sql")


@dataclass
class Experiment:
    name: str
    conn: psycopg.Connection

    def run(self, crash: str = "") -> str:
        env = dict(os.environ, PGOPTIONS=f"-c search_path={self.name}",
                   KAFKA_BOOTSTRAP_SERVERS=BROKER, KAFKA_GROUP_ID=self.name,
                   KAFKA_TOPIC=self.name, TEST_CRASH_AFTER_DB_COMMIT=crash)
        result = subprocess.run([sys.executable, "-m", "streaming_pipeline.consumer"],
                                capture_output=True, timeout=120, text=True, env=env)
        assert result.returncode == (86 if crash else 0), result.stderr
        return result.stderr

    def offsets(self) -> dict[int, int]:
        client = Consumer({"bootstrap.servers": BROKER, "group.id": self.name,
                           "enable.auto.commit": False, "enable.auto.offset.store": False})
        try:
            parts = client.committed([TopicPartition(self.name, p) for p in range(3)], timeout=20)
            assert all(tp.error is None for tp in parts)
            return {tp.partition: tp.offset for tp in parts}
        finally:
            client.close()

    def snapshot(self) -> dict[str, list[tuple]]:
        # Exclude experiment names and wall-clock audit times, compare closure flags.
        queries = {
            "windows": """SELECT sensor_id, window_start, window_end, event_count, temperature_sum,
                          average_temperature, closed_at IS NOT NULL FROM window_aggregates ORDER BY 1,2""",
            "events": "SELECT event_id, partition_id, kafka_offset FROM processed_events ORDER BY 1",
            "late": """SELECT event_id, sensor_id, event_timestamp, temperature, watermark
                       FROM late_events ORDER BY 1""",
            "invalid": """SELECT partition_id, kafka_offset, raw_payload, failure_reason
                          FROM dead_letters ORDER BY 1,2""",
            "state": """SELECT partition_id, next_offset, max_event_time, watermark, replay_complete
                        FROM consumer_state ORDER BY 1""",
        }
        return {name: self.conn.execute(query).fetchall() for name, query in queries.items()}


def experiment(path: Path | None = REPLAY) -> Experiment:
    name = "recovery_" + uuid4().hex
    conn = psycopg.connect(autocommit=True)
    conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
    conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(name)))
    conn.execute(MIGRATION.read_text(encoding="utf-8"))
    if path:
        initialize(BROKER, name)
        publish(BROKER, name, path, interval=1, speed=0)
    return Experiment(name, conn)


def check_results(snapshot: dict[str, list[tuple]]) -> None:
    assert {key: len(rows) for key, rows in snapshot.items()} == {
        "windows": 120, "events": 594, "late": 15, "invalid": 6, "state": 3,
    }
    assert all(row[-1] and row[1] == 201 for row in snapshot["state"])
    assert all(row[-1] for row in snapshot["windows"])
    assert sum(row[3] for row in snapshot["windows"]) == 579
    # Fixture labels provide a separate arithmetic check before Phase 7 verification.
    expected = defaultdict(list)
    for row in read(REPLAY):
        if row.kind in ("normal", "within"):
            event = json.loads(row.payload, parse_float=Decimal)
            stamp = datetime.fromisoformat(event["event_timestamp"])
            start = stamp.replace(second=30 if stamp.second >= 30 else 0, microsecond=0)
            expected[event["sensor_id"], start].append(event["temperature"])
    for sensor, start, end, count, total, average, closed in snapshot["windows"]:
        values = expected.pop((sensor, start))
        assert (end - start).total_seconds() == 30
        assert (count, total) == (len(values), sum(values))
        assert abs(average - total / count) < Decimal("1e-14")
    assert not expected
    print("Verified 120 counts, sums and averages. Total temperature:",
          sum(w[4] for w in snapshot["windows"]))


@pytest.fixture(scope="module")
def baseline() -> dict[str, list[tuple]]:
    test = experiment()
    with test.conn:
        test.run()
        snapshot = test.snapshot()
        check_results(snapshot)
        assert test.offsets() == {0: 201, 1: 201, 2: 201}
        test.run()
        assert test.snapshot() == snapshot
        # Force actual coordinate redelivery at the repository boundary without resetting Kafka.
        checkpoint = restore(test.conn, test.name)
        offsets = [0, 0, 0]
        for row in read(REPLAY):
            p = row.partition
            raw = RawRecord(test.name, p, offsets[p], row.key.encode() if row.key else None,
                            row.payload.encode(), (("replay-end", b"1"),) if row.kind == "end" else ())
            assert persist(test.conn, checkpoint, raw) == (checkpoint, "redelivery")
            offsets[p] += 1
        assert test.snapshot() == snapshot
        print("Completed restart and all 603 coordinate redeliveries unchanged")
        return snapshot


@pytest.mark.parametrize("failpoint", ["accepted", "late", "invalid", "end", "final"])
def test_process_crash(baseline: dict[str, list[tuple]], failpoint: str) -> None:
    test = experiment()
    with test.conn:
        log = test.run(failpoint)
        crash = json.loads(next(line for line in log.splitlines() if '"test_crash"' in line))
        p, offset = crash["partition"], crash["offset"]
        before = test.snapshot()
        durable = {row[0]: row[1] for row in before["state"]}
        committed = test.offsets()
        assert durable[p] == offset + 1
        assert (committed[p] == offset if offset else committed[p] < 0)
        if failpoint == "accepted":
            assert sum(row[3] for row in before["windows"]) == 1
        elif failpoint == "end" or failpoint == "final":
            assert sum(row[-1] for row in before["state"]) == (1 if failpoint == "end" else 3)
        else:
            assert len(before[failpoint]) == 1
        print(f"{failpoint}: partition {p}, DB next {durable[p]}, Kafka {committed[p]}")
        assert "offset_repaired" in test.run()
        assert test.offsets() == {0: 201, 1: 201, 2: 201}
        assert test.snapshot() == baseline
        print("All five tables match baseline")


def test_duplicates_at_new_offsets(tmp_path: Path, baseline: dict[str, list[tuple]]) -> None:
    rows = list(read(REPLAY))
    # Repeat an accepted reading with a much later timestamp to expose watermark changes.
    valid = next(r for r in rows if r.kind == "normal")
    future = json.loads(valid.payload)
    future["event_timestamp"] = "2030-01-01T00:00:00Z"
    late = next(r for r in rows if r.kind == "beyond")
    invalid = next(r for r in rows if r.kind == "broken_json")
    path = tmp_path / "duplicates.jsonl"
    save(path, rows[:-3] + [valid, replace(valid, payload=json.dumps(future)), late, invalid] + rows[-3:])
    test = experiment(path)
    with test.conn:
        test.run()
        snap = test.snapshot()
        for key in ("windows", "events", "late"):
            assert snap[key] == baseline[key]
        assert [r[2:] for r in snap["state"]] == [r[2:] for r in baseline["state"]]
        assert len(snap["invalid"]) == 7
        assert sum(row[1] for row in snap["state"]) == 607
        assert sum(test.offsets().values()) == 607


def test_rollback_and_commit_failure() -> None:
    from unittest.mock import Mock

    test = experiment(None)
    with test.conn as conn:
        before = restore(conn, test.name)
        row = next(r for r in read(REPLAY) if r.kind == "normal")
        record = RawRecord(test.name, row.partition, 0, row.key.encode(), row.payload.encode())
        client = Mock()
        conn.execute("ALTER TABLE consumer_state ADD CONSTRAINT fail_write CHECK (next_offset < 1)")
        with pytest.raises(psycopg.errors.CheckViolation):
            process(conn, client, before, record)
        client.commit.assert_not_called()
        assert not any(test.snapshot().values())
        conn.execute("ALTER TABLE consumer_state DROP CONSTRAINT fail_write")
        client.commit.side_effect = ConnectionError("simulated Kafka failure")
        with pytest.raises(ConnectionError):
            process(conn, client, before, record)
        assert before.offsets == (0, 0, 0)
        after = restore(conn, test.name)
        assert after.offsets[row.partition] == 1
        assert persist(conn, after, record) == (after, "redelivery")
        assert test.snapshot()["windows"][0][3] == 1


def test_exclusive_owner_and_repeated_marker() -> None:
    test = experiment(None)
    with test.conn as conn:
        checkpoint = restore(conn, test.name)
        with psycopg.connect(autocommit=True, options=f"-c search_path={test.name}") as other:
            with pytest.raises(RuntimeError, match="already owns"):
                restore(other, test.name)
        marker = RawRecord(test.name, 0, 0, None, b'{"type":"end_of_replay"}', (("replay-end", b"1"),))
        first, _ = persist(conn, checkpoint, marker)
        second, _ = persist(conn, first, replace(marker, offset=1))
        assert first.state == second.state
        assert second.offsets == (2, 0, 0)
        assert restore(conn, test.name) == second
