"""Classify wire records without Kafka or database dependencies."""
import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from .simulator import PARTITIONS


@dataclass(frozen=True)
class RawRecord:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    payload: bytes | None
    headers: tuple[tuple[str, bytes | None], ...] = ()


@dataclass(frozen=True)
class Event:
    event_id: UUID
    event_timestamp: datetime
    sensor_id: str
    temperature: float


@dataclass(frozen=True)
class ReplayEnd:
    partition: int


@dataclass(frozen=True)
class ValidationError:
    code: str
    reason: str


Result = Event | ReplayEnd | ValidationError


def _object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate JSON key")
    return fields


def sensor_partition(sensor: str) -> int:
    # Compute modulo without parsing an arbitrarily long integer.
    remainder = 0
    for digit in sensor[7:]:
        remainder = (10 * remainder + int(digit)) % PARTITIONS
    return (remainder - 1) % PARTITIONS


def classify(record: RawRecord) -> Result:
    marker = ValidationError("invalid_marker", "Expected one replay-end=1 header, null key and exact end object")
    flagged = any(name == "replay-end" for name, _ in record.headers)
    if record.partition not in range(PARTITIONS):
        return ValidationError("wrong_partition", "Partition outside topic layout")
    if record.payload is None:
        return marker if flagged else ValidationError("null_payload", "Kafka value is null")
    try:
        data = json.loads(record.payload.decode("utf-8"), object_pairs_hook=_object)
    except UnicodeDecodeError:
        return marker if flagged else ValidationError("invalid_utf8", "Payload is not UTF-8")
    except (ValueError, RecursionError):
        return marker if flagged else ValidationError("invalid_json", "Malformed, duplicate or excessive JSON")

    if flagged or (isinstance(data, dict) and data.get("type") == "end_of_replay"):
        if (record.headers == (("replay-end", b"1"),) and record.key is None
                and data == {"type": "end_of_replay"}):
            return ReplayEnd(record.partition)
        return marker

    if not isinstance(data, dict):
        return ValidationError("invalid_shape", "Expected a JSON object")
    for field in ("event_id", "event_timestamp", "sensor_id", "temperature"):
        if field not in data:
            return ValidationError("missing_field", f"Missing required field {field}")

    identifier = data["event_id"]
    if not isinstance(identifier, str) or not re.fullmatch(
        r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}", identifier
    ):
        return ValidationError("invalid_event_id", "Expected a hyphenated UUID")

    stamp = data["event_timestamp"]
    try:
        if not isinstance(stamp, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt ][0-9]{2}:[0-5][0-9]"
            r"(?::[0-5][0-9](?:[.,][0-9]+)?)?(?:Z|[+-][0-9]{2}(?::?[0-5][0-9])?)", stamp
        ):
            raise ValueError
        instant = datetime.fromisoformat(stamp).astimezone(UTC)
    except (ValueError, OverflowError):
        return ValidationError("invalid_timestamp", "Expected an ISO 8601 timestamp with UTC offset")

    sensor = data["sensor_id"]
    if (not isinstance(sensor, str) or sensor == "sensor-000"
            or not re.fullmatch(r"sensor-(?:[0-9]{3}|[1-9][0-9]{3,})", sensor)):
        return ValidationError("invalid_sensor", "Expected a positive sensor number padded to three digits")
    value = data["temperature"]
    try:
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ValueError
    except (ValueError, OverflowError):
        return ValidationError("invalid_temperature", "Expected a finite numeric temperature")
    if record.key != sensor.encode():
        return ValidationError("key_mismatch", "Kafka key must equal sensor_id bytes")
    if record.partition != sensor_partition(sensor):
        return ValidationError("wrong_partition", "Partition does not match sensor_id")
    return Event(UUID(identifier), instant, sensor, float(value))
