"""Measure the actual consumer on fully published, isolated Kafka replays."""
import argparse
import hashlib
import json
import os
import platform
import statistics
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import confluent_kafka
import pandas as pd
import psycopg
from confluent_kafka import Consumer, TopicPartition
from psycopg import sql

from scripts.verify import verify
from streaming_pipeline.producer import initialize, publish
from streaming_pipeline.simulator import Settings, generate, inject, save

BROKER = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")


def lag(name: str, offsets: list[int]) -> list[int]:
    client = Consumer({"bootstrap.servers": BROKER, "group.id": name,
                       "enable.auto.commit": False, "enable.auto.offset.store": False,
                       "allow.auto.create.topics": False})
    try:
        positions = client.committed([TopicPartition(name, i) for i in range(3)], timeout=30)
        remaining = []
        for pos in sorted(positions, key=lambda tp: tp.partition):
            if pos.error or pos.offset != offsets[pos.partition]:
                raise RuntimeError(f"Unconfirmed consumer position {pos}")
            _, high = client.get_watermark_offsets(pos, timeout=10)
            remaining.append(high - pos.offset)
        return remaining
    finally:
        client.close()


def run(path: Path, count: int, trial: int) -> dict:
    name = "bench_" + uuid4().hex
    initialize(BROKER, name)
    env = dict(os.environ, KAFKA_BOOTSTRAP_SERVERS=BROKER, KAFKA_TOPIC=name,
               KAFKA_GROUP_ID=name, PGOPTIONS=f"-c search_path={name}",
               TEST_CRASH_AFTER_DB_COMMIT="")
    with psycopg.connect(autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(name)))
        conn.execute(Path("db/migrations/001_initial.sql").read_text(encoding="utf-8"))
        print(f"Starting {count} records, trial {trial}, {name}", flush=True)
        start = time.perf_counter()
        publish(BROKER, name, path, interval=1, speed=0)
        result = subprocess.run([sys.executable, "-m", "streaming_pipeline.consumer"],
                                env=env, text=True, capture_output=True, timeout=1800)
        end_to_end = time.perf_counter() - start
        if result.returncode:
            raise RuntimeError(result.stderr)
        summary = next(json.loads(line) for line in result.stderr.splitlines()
                       if line.startswith('{"action": "replay_complete"'))
        seconds = summary["processing_seconds"]
        counts = summary["counts"]
        accepted = counts.get("accepted", 0)
        valid = accepted + counts.get("late", 0)
        data = sum(counts.values()) - counts.get("end", 0)
        remaining = lag(name, summary["offsets"])
        checks = verify(path, conn, name)
        actual = checks["postgres"]
        if (checks["mismatch_count"] or remaining != [0, 0, 0] or counts.get("end") != 3
                or data != count or actual["data_messages"] != data or actual["valid_unique"] != valid
                or actual["accepted"] != accepted or actual["dead_letters"] != counts.get("invalid", 0)):
            raise RuntimeError(f"Run failed: {summary}, lag={remaining}, checks={checks}")
        return {
            "trial": trial, "experiment": name, "data_messages": data, "valid_events": valid,
            "consumer_seconds": seconds, "data_per_second": data / seconds,
            "valid_per_second": valid / seconds, "publish_to_exit_seconds": end_to_end,
            "lag": remaining, "verification": checks,
        }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--sizes", nargs="+", type=int, default=[600, 10000])
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.runs < 1 or any(n <= 0 for n in args.sizes):
        parser.error("Positive sizes and runs required")
    with psycopg.connect() as conn:
        pg_version = conn.execute("SHOW server_version").fetchone()[0]
    report = {
        "started_utc": datetime.now(UTC).isoformat(), "seed": args.seed,
        "python": platform.python_version(), "pandas": pd.__version__,
        "psycopg": psycopg.__version__, "postgres": pg_version,
        "confluent_kafka": confluent_kafka.__version__, "platform": platform.platform(),
        "runs": [], "median_data_per_second": {},
    }
    with TemporaryDirectory() as folder:
        path = Path(folder) / "replay.jsonl"
        for size in args.sizes:
            settings = Settings(count=size, seed=args.seed)
            save(path, inject(generate(settings), settings))
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            rates = []
            for trial in range(1, args.runs + 1):
                row = run(path, size, trial)
                row["replay_sha256"] = digest
                print(json.dumps(row), flush=True)
                report["runs"].append(row)
                rates.append(row["data_per_second"])
                report["median_data_per_second"][size] = statistics.median(rates)
                if args.output:
                    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report["median_data_per_second"]))


if __name__ == "__main__":
    main()
