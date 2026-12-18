from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException, TopicPartition

from streaming_pipeline import consumer
from streaming_pipeline.persistence import Checkpoint
from streaming_pipeline.validation import RawRecord


def test_commit_order(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = []
    record = RawRecord("topic", 1, 7, None, None)
    before = Checkpoint(offsets=(0, 7, 0))
    after = Checkpoint(offsets=(0, 8, 0))

    def saved(*args: object) -> tuple[Checkpoint, str]:
        calls.append("postgres")
        return after, "invalid"

    def committed(offsets: list[TopicPartition], asynchronous: bool) -> list[TopicPartition]:
        assert not asynchronous
        assert [(tp.topic, tp.partition, tp.offset) for tp in offsets] == [("topic", 1, 8)]
        calls.append("kafka")
        return offsets

    client = Mock()
    client.commit.side_effect = committed
    monkeypatch.setattr(consumer, "persist", saved)
    assert consumer.process(Mock(), client, before, record) == (after, "invalid")
    assert calls == ["postgres", "kafka"]
    monkeypatch.setattr(consumer, "persist", Mock(side_effect=ConnectionError))
    with pytest.raises(ConnectionError):
        consumer.process(Mock(), client, before, record)
    assert client.commit.call_count == 1


@pytest.mark.parametrize("ahead,low,high", [(5, 0, 8), (1, 4, 8), (1, 0, 2)])
def test_inconsistent_offsets_stop_before_any_repairs(ahead: int, low: int, high: int) -> None:
    client = Mock()
    client.list_topics.return_value.topics = {"t": Mock(partitions={p: Mock(leader=1) for p in range(3)})}
    client.committed.return_value = [TopicPartition("t", p, v) for p, v in enumerate([0, ahead, 0])]
    client.get_watermark_offsets.side_effect = [(0, 8), (low, high), (0, 8)]
    with pytest.raises(RuntimeError):
        consumer.reconcile(client, "t", Checkpoint(offsets=(1, 3, 0)))
    client.commit.assert_not_called()
    client.assign.assert_not_called()


def test_coordinator_startup(monkeypatch: pytest.MonkeyPatch) -> None:
    client = Mock()
    client.list_topics.return_value.topics = {"t": Mock(partitions={p: Mock(leader=1) for p in range(3)})}
    client.committed.side_effect = [
        KafkaException(KafkaError(KafkaError.NOT_COORDINATOR)),
        [TopicPartition("t", p, 0) for p in range(3)],
    ]
    client.get_watermark_offsets.return_value = (0, 0)
    monkeypatch.setattr(consumer.time, "sleep", lambda _: None)
    consumer.reconcile(client, "t", Checkpoint())
    assert client.committed.call_count == 2
    client.assign.assert_called_once()
    client.commit.assert_not_called()
