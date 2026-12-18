"""Dead-letter writes participate in the caller's transaction."""
from psycopg import Cursor

from .validation import RawRecord, ValidationError


def insert_dead_letter(cursor: Cursor, record: RawRecord, error: ValidationError) -> bool:
    """Return whether a new row was inserted. Never commit or roll back here."""
    cursor.execute(
        """
        INSERT INTO dead_letters (topic, partition_id, kafka_offset, raw_payload, failure_reason)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (topic, partition_id, kafka_offset) DO NOTHING
        """,
        (record.topic, record.partition, record.offset, record.payload,
         f"{error.code}: {error.reason}"),
    )
    return cursor.rowcount == 1
