"""Create the fixed topic and publish a saved stream."""
import json
import logging
import math
import time
from pathlib import Path

from confluent_kafka import KafkaError, KafkaException, Message, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from .simulator import PARTITIONS, Record, read


def report(action: str, **fields: object) -> None:
    logging.info(json.dumps({"action": action, **fields}))


def initialize(broker: str, topic: str) -> None:
    admin = AdminClient({"bootstrap.servers": broker, "allow.auto.create.topics": False})
    spec = NewTopic(topic, num_partitions=PARTITIONS, replication_factor=1)
    try:
        admin.create_topics([spec], request_timeout=30)[topic].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    for _ in range(20):
        meta = admin.list_topics(timeout=5).topics.get(topic)
        if meta and meta.partitions:
            if len(meta.partitions) != PARTITIONS or any(
                len(p.replicas) != 1 for p in meta.partitions.values()
            ):
                raise RuntimeError("Existing topic requires three partitions and one replica")
            if all(p.leader >= 0 for p in meta.partitions.values()):
                report("topic_ready", topic=topic, partitions=PARTITIONS)
                return
        time.sleep(0.5)
    raise RuntimeError("Topic leaders unavailable")


def publish(broker: str, topic: str, path: Path, interval: float, speed: float) -> None:
    if speed < 0 or not math.isfinite(speed) or not 0 < interval < math.inf:
        raise ValueError("Use positive interval and nonnegative finite speed")
    producer = Producer({
        "bootstrap.servers": broker, "enable.idempotence": True,
        "allow.auto.create.topics": False, "delivery.timeout.ms": 30000,
    })
    delivered = failed = queued = 0

    def receipt(error: KafkaError | None, message: Message) -> None:
        nonlocal delivered, failed
        if error:
            failed += 1
            report("delivery_error", reason=str(error), partition=message.partition())
        else:
            delivered += 1

    def send(row: Record) -> None:
        while True:
            if failed:
                raise RuntimeError("Kafka rejected a delivery")
            try:
                producer.produce(topic, key=row.key, value=row.payload.encode(),
                                 partition=row.partition, on_delivery=receipt,
                                 headers={"replay-end": b"1"} if row.kind == "end" else None)
                break
            except BufferError:
                producer.poll(0.1)
        producer.poll(0)

    def drain() -> None:
        if producer.flush(40) or failed:
            raise RuntimeError("Kafka delivery incomplete")

    try:
        start = time.monotonic()
        ends = []
        for row in read(path):
            if row.kind == "end":
                ends.append(row)
                continue
            if ends or row.partition not in range(PARTITIONS):
                raise ValueError("Invalid replay order or partition")
            if speed:
                time.sleep(max(0, start + queued * interval / speed - time.monotonic()))
            send(row)
            queued += 1
        if [r.partition for r in ends] != list(range(PARTITIONS)):
            raise ValueError("Expected one final marker per partition")
        drain()
        for row in ends:
            send(row)
            queued += 1
        drain()
    finally:
        producer.flush(40)
        report("delivery_summary", topic=topic, queued=queued, delivered=delivered,
               failed=failed, unconfirmed=queued - delivered - failed)
