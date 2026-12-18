"""Translate one Kafka message without polling or changing consumer offsets."""
from confluent_kafka import KafkaException, Message

from .validation import RawRecord


def from_message(message: Message) -> RawRecord:
    if message.error() is not None:
        raise KafkaException(message.error())
    return RawRecord(message.topic(), message.partition(), message.offset(),
                     message.key(), message.value(), tuple(message.headers() or ()))
