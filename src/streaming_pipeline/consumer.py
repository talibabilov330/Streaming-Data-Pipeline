"""Single-process, finite replay consumer. PostgreSQL is the recovery authority."""
import logging
import os
import time
from collections import Counter

import psycopg
from confluent_kafka import OFFSET_INVALID, Consumer, KafkaError, KafkaException, TopicPartition

from .kafka_records import from_message
from .persistence import Checkpoint, persist, restore
from .producer import report
from .simulator import PARTITIONS
from .validation import RawRecord


def commit_offset(client: Consumer, topic: str, partition: int, offset: int) -> None:
    position = TopicPartition(topic, partition, offset)
    result = client.commit(offsets=[position], asynchronous=False)
    if len(result) != 1 or result[0].error is not None:
        raise RuntimeError(f"Kafka offset commit failed: {result}")


def reconcile(client: Consumer, topic: str, checkpoint: Checkpoint) -> None:
    for _ in range(60):
        metadata = client.list_topics(timeout=10).topics.get(topic)
        if metadata and metadata.partitions:
            if set(metadata.partitions) != set(range(PARTITIONS)):
                raise RuntimeError("Unexpected partition layout")
            if all(p.leader >= 0 for p in metadata.partitions.values()):
                break
        time.sleep(1)
    else:
        raise RuntimeError("Kafka topic unavailable")

    positions = [TopicPartition(topic, p, offset) for p, offset in enumerate(checkpoint.offsets)]
    # A newly started broker may still be electing the group coordinator.
    for attempt in range(10):
        try:
            committed = client.committed(positions, timeout=10)
            break
        except KafkaException as exc:
            if attempt == 9 or exc.args[0].code() not in (
                KafkaError.NOT_COORDINATOR, KafkaError.COORDINATOR_NOT_AVAILABLE,
                KafkaError.COORDINATOR_LOAD_IN_PROGRESS, KafkaError._WAIT_COORD,
            ):
                raise
            time.sleep(1)
    repairs = []
    for position in committed:
        p = position.partition
        durable = checkpoint.offsets[p]
        low, high = client.get_watermark_offsets(position, timeout=10)
        if position.error or (position.offset < 0 and position.offset != OFFSET_INVALID):
            raise RuntimeError(f"Cannot verify group offset: {position}")
        if position.offset > durable:
            raise RuntimeError(f"Kafka ahead of PostgreSQL on partition {p}")
        if not low <= durable <= high:
            raise RuntimeError(f"Checkpoint outside retained offsets on partition {p}")
        if durable and position.offset < durable:
            repairs.append((p, durable))

    # Manual assignment avoids group rebalances. Never rewind a group on an error.
    active = [tp for tp in positions if not checkpoint.state.partitions[tp.partition].replay_complete]
    if active:
        client.assign(active)
    for p, offset in repairs:
        commit_offset(client, topic, p, offset)
        report("offset_repaired", partition=p, offset=offset)


def process(conn: psycopg.Connection, client: Consumer, checkpoint: Checkpoint,
            record: RawRecord, fail_after: str = "") -> tuple[Checkpoint, str]:
    updated, kind = persist(conn, checkpoint, record)
    if kind == "redelivery":
        return updated, kind
    if fail_after == kind or (fail_after == "final" and updated.state.complete):
        report("test_crash", kind=kind, partition=record.partition, offset=record.offset)
        os._exit(86)
    commit_offset(client, record.topic, record.partition, record.offset + 1)
    return updated, kind


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    topic = os.getenv("KAFKA_TOPIC", "temperature-readings")
    group = os.getenv("KAFKA_GROUP_ID", "temperature-processor")
    fail_after = os.getenv("TEST_CRASH_AFTER_DB_COMMIT", "")
    if fail_after not in ("", "accepted", "late", "invalid", "end", "final"):
        raise ValueError("Unknown test failpoint")
    client = Consumer({
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
        "group.id": group, "enable.auto.commit": False, "enable.auto.offset.store": False,
        "allow.auto.create.topics": False, "auto.offset.reset": "error",
    })
    counts = Counter()
    first_delivery = None
    elapsed = 0.0
    try:
        with psycopg.connect(autocommit=True, connect_timeout=10) as conn:
            checkpoint = restore(conn, topic)
            reconcile(client, topic, checkpoint)
            report("restored", topic=topic, group=group, offsets=checkpoint.offsets)
            while not checkpoint.state.complete:
                message = client.poll(1)
                if message is None:
                    continue
                if first_delivery is None:
                    first_delivery = time.perf_counter()
                record = from_message(message)
                if record.topic != topic or record.partition not in range(PARTITIONS):
                    raise RuntimeError("Unexpected assignment")
                checkpoint, kind = process(conn, client, checkpoint, record, fail_after)
                if checkpoint.state.complete:
                    elapsed = time.perf_counter() - first_delivery
                counts[kind] += 1
                if kind == "end" and not checkpoint.state.complete:
                    client.pause([TopicPartition(topic, record.partition)])
            report("replay_complete", offsets=checkpoint.offsets, counts=counts,
                   processing_seconds=elapsed)
    finally:
        client.close()


if __name__ == "__main__":
    main()
