import json
from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID

import pytest

from streaming_pipeline.validation import Event, RawRecord, ReplayEnd, ValidationError, classify

DATA = dict(event_id="a4913317-61f9-5974-bcf1-a9264cd7760f",
            event_timestamp="2026-01-01T04:00:00+04:00", sensor_id="sensor-001", temperature=19.5)
BASE = RawRecord("test", 0, 1, b"sensor-001", json.dumps(DATA).encode())
END = RawRecord("test", 2, 8, None, b'{"type":"end_of_replay"}', (("replay-end", b"1"),))


def rejected(record: RawRecord, code: str) -> None:
    result = classify(record)
    assert isinstance(result, ValidationError)
    assert result.code == code and result.reason


def test_valid_and_utc() -> None:
    assert classify(BASE) == Event(UUID(DATA["event_id"]), datetime(2026, 1, 1, tzinfo=UTC),
                                   "sensor-001", 19.5)


@pytest.mark.parametrize("field", DATA)
def test_missing(field: str) -> None:
    fields = DATA.copy()
    del fields[field]
    rejected(replace(BASE, payload=json.dumps(fields).encode()), "missing_field")


@pytest.mark.parametrize("field,values,code", [
    ("event_id", [None, 2, {}, "xxx", "g" * 36], "invalid_event_id"),
    ("event_timestamp", [1, [], "2026-01-01T12:00:00", "2026-02-30T00:00:00Z",
                         "bad", "0001-01-01T00:00:00+01:00", "2026-01-01T00:00+01:99"],
     "invalid_timestamp"),
    ("sensor_id", ["", " ", "sensor-000", "sensor-1", "sensor-0001", 1, None], "invalid_sensor"),
    ("temperature", [True, False, "12", None, [], {}, float("nan"), float("inf"),
                     -float("inf"), 10**500], "invalid_temperature"),
])
def test_invalid_values(field: str, values: list[object], code: str) -> None:
    for value in values:
        rejected(replace(BASE, payload=json.dumps({**DATA, field: value}).encode()), code)


@pytest.mark.parametrize("payload,code", [
    (b"{", "invalid_json"), (b'{"a":1,"a":2}', "invalid_json"),
    (b"[" * 2000, "invalid_json"), (b"\xff", "invalid_utf8"),
    (b"[]", "invalid_shape"), (None, "null_payload"),
])
def test_invalid_wire_data(payload: bytes | None, code: str) -> None:
    rejected(replace(BASE, payload=payload), code)


def test_routing() -> None:
    for key in (None, b"sensor-002", b"\xff"):
        rejected(replace(BASE, key=key), "key_mismatch")
    for partition in (-1, 1, 3):
        rejected(replace(BASE, partition=partition), "wrong_partition")


def test_marker() -> None:
    assert classify(END) == ReplayEnd(2)
    for bad in (replace(END, key=b""), replace(END, headers=()),
                replace(END, headers=END.headers * 2), replace(END, payload=b"{"),
                replace(END, headers=(("replay-end", b"0"),)),
                replace(END, payload=b'{"type":"end_of_replay","extra":1}'),
                replace(BASE, headers=END.headers)):
        rejected(bad, "invalid_marker")


def test_burst_then_valid() -> None:
    for i in range(100):
        rejected(replace(BASE, offset=i, payload=b"{"), "invalid_json")
    assert isinstance(classify(replace(BASE, offset=100)), Event)
