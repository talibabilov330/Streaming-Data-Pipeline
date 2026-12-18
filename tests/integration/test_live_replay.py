"""Opt-in check of the default replay using live Kafka and a private SQL table."""
import os
from collections import Counter
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from confluent_kafka import Consumer, TopicPartition

from streaming_pipeline.dead_letters import insert_dead_letter
from streaming_pipeline.kafka_records import from_message
from streaming_pipeline.simulator import read
from streaming_pipeline.validation import Event, RawRecord, ReplayEnd, ValidationError, classify

pytestmark = pytest.mark.skipif(os.getenv("CHECK_REPLAY") != "1", reason="requires live replay")


def test_live_replay() -> None:
    rows = list(read(Path("data/replays/replay.jsonl")))
    topic = os.getenv("KAFKA_TOPIC", "temperature-readings")
    client = Consumer({
        "bootstrap.servers": "kafka:29092", "group.id": f"validation-{uuid4()}",
        "enable.auto.commit": False, "enable.auto.offset.store": False,
        "allow.auto.create.topics": False, "auto.offset.reset": "error",
    })
    counts = Counter()
    failures = []
    try:
        for p in range(3):
            expected = [r for r in rows if r.partition == p]
            tp = TopicPartition(topic, p)
            low, high = client.get_watermark_offsets(tp, timeout=10)
            assert high - low >= len(expected)
            start = high - len(expected)
            client.assign([TopicPartition(topic, p, start)])
            saw_bad = recovered = False
            for offset, row in enumerate(expected, start):
                message = client.poll(10)
                assert message is not None
                record = from_message(message)
                assert record == RawRecord(topic, p, offset, row.key.encode() if row.key else None,
                                           row.payload.encode(),
                                           (("replay-end", b"1"),) if row.kind == "end" else ())
                result = classify(record)
                counts[type(result).__name__] += 1
                if isinstance(result, ValidationError):
                    failures.append((record, result))
                    saw_bad = True
                elif isinstance(result, Event) and saw_bad:
                    recovered = True
                elif isinstance(result, ReplayEnd):
                    assert offset == high - 1
            assert not saw_bad or recovered
    finally:
        client.close()
    print(dict(counts))
    assert counts == {"Event": 594, "ValidationError": 6, "ReplayEnd": 3}

    with psycopg.connect(host="postgres", dbname=os.environ["POSTGRES_DB"],
                         user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"],
                         autocommit=True) as conn:
        with conn.transaction(force_rollback=True), conn.cursor() as cur:
            cur.execute("CREATE TEMP TABLE dead_letters (LIKE public.dead_letters INCLUDING ALL)")
            cur.execute("SET LOCAL search_path TO pg_temp")
            for record, error in failures:
                assert insert_dead_letter(cur, record, error)
                assert not insert_dead_letter(cur, record, error)
            cur.execute("SELECT topic, partition_id, kafka_offset, raw_payload, failure_reason FROM dead_letters")
            assert set(cur.fetchall()) == {
                (r.topic, r.partition, r.offset, r.payload, f"{e.code}: {e.reason}")
                for r, e in failures
            }
            print("Six exact rows after twelve inserts")
            for i, payload in enumerate((b"\xff\x00", b"", None)):
                raw = RawRecord("binary-test", 0, i, None, payload)
                error = classify(raw)
                assert isinstance(error, ValidationError)
                assert insert_dead_letter(cur, raw, error)
                cur.execute("SELECT raw_payload FROM dead_letters WHERE topic=%s AND kafka_offset=%s",
                            (raw.topic, i))
                assert cur.fetchone() == (payload,)
        assert conn.execute("SELECT to_regclass('pg_temp.dead_letters')").fetchone() == (None,)
        print("Binary probes passed and temporary table rolled back")
