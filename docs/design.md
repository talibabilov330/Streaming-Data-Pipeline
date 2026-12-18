# Design decisions

## 1. Why three partitions and a sensor key? What order is guaranteed?

Three partitions split six default sensors into three pairs, leave room for
three independent partition readers and keep this single-broker exercise
small. One replica fits the one broker. [producer.py lines 18–37](../src/streaming_pipeline/producer.py#L18-L37)
creates the topic and checks its layout in `initialize`.

The UTF-8 key identifies the sensor. The explicit partition, computed as
`(sensor number - 1) % 3`, keeps all its readings together. See
[`generate` in simulator.py lines 46–63](../src/streaming_pipeline/simulator.py#L46-L63)
and [`sensor_partition` in validation.py lines 51–56](../src/streaming_pipeline/validation.py#L51-L56).
[`inject` in simulator.py lines 66–118](../src/streaming_pipeline/simulator.py#L66-L118)
holds selected readings behind later records before publishing.
[`publish` in producer.py lines 40–93](../src/streaming_pipeline/producer.py#L40-L93)
uses idempotent production and the recorded key and partition. Readers see
the sensor's **publish order** within that partition. Timestamps can decrease,
and Kafka establishes no global order across partitions.

## 2. What if the consumer dies between database write and offset commit?

[`persist` in persistence.py lines 98–125](../src/streaming_pipeline/persistence.py#L98-L125)
checks for gaps and redelivery. Lines 108–124 put the record effects and
next offset in the same PostgreSQL transaction. A crash before COMMIT rolls
back both. A successful exit from the transaction makes both durable before
line 125 returns. [`process` in consumer.py lines 72–81](../src/streaming_pipeline/consumer.py#L72-L81)
calls persistence first. The test kill on line 79 precedes the Kafka commit
of offset + 1 on line 80. [`commit_offset` lines 17–21](../src/streaming_pipeline/consumer.py#L17-L21)
waits for Kafka and checks the result.

If offset 59 was processed, PostgreSQL can hold next offset 60 while Kafka
still reports 59. [`restore` in persistence.py lines 19–48](../src/streaming_pipeline/persistence.py#L19-L48)
reloads the committed windows, times, completion flags and offsets.
[`reconcile` in consumer.py lines 24–69](../src/streaming_pipeline/consumer.py#L24-L69)
checks Kafka positions and retention, assigns unfinished partitions at the
database offsets and repairs lagging commits even for completed partitions.
It stops if Kafka is ahead. This also resolves an uncertain COMMIT on restart.
[`test_process_crash` lines 131–153](../tests/integration/test_recovery.py#L131-L153)
compares the five tables with an uninterrupted run after five real process exits.

## 3. When is a window closed? Where do late events go?

[`bounds` in windowing.py lines 14–19](../src/streaming_pipeline/windowing.py#L14-L19)
assigns a UTC timestamp to an epoch-aligned interval [start, start + 30 s).
Each partition advances its watermark to its greatest valid, unique event
time minus 10 seconds. One busy partition cannot close another's windows.
[`_advance` lines 62–82](../src/streaming_pipeline/windowing.py#L62-L82)
tests the previous watermark before adding the reading. If the exclusive
end is at or before that watermark, it returns a LateEvent and the unchanged
state, even for a window with no existing row. Otherwise it updates the
count and sum, then closes eligible windows. At 12:00:40 UTC the watermark
reaches 12:00:30, so a subsequent 12:00:29 reading is late.

[`_apply` in persistence.py lines 71–95](../src/streaming_pipeline/persistence.py#L71-L95)
records late UUIDs, values and rejection watermarks separately.
[`apply_record` in windowing.py lines 85–110](../src/streaming_pipeline/windowing.py#L85-L110)
finalizes one partition's remaining windows on its end marker without
advancing event time. Repeated markers leave that state unchanged.

## 4. What guarantee is provided, and how could it be strengthened?

Kafka delivery is **at least once**. PostgreSQL effects are idempotent for
one isolated, contiguous replay with stable IDs, fixed routing and an
exclusive consumer. [`main` in consumer.py lines 91–115](../src/streaming_pipeline/consumer.py#L91-L115)
disables automatic commit and storage. [`_apply` lines 71–82](../src/streaming_pipeline/persistence.py#L71-L82)
claims an event before it can affect aggregates or watermarks. The
[SQL keys at lines 19–46](../db/migrations/001_initial.sql#L19-L46)
enforce event and coordinate uniqueness. [`insert_dead_letter` lines 7–18](../src/streaming_pipeline/dead_letters.py#L7-L18)
deduplicates by coordinate, so identical invalid bytes at a new offset
remain a distinct observation.

There is no atomic commit across Kafka and PostgreSQL. A durable experiment
ID and topic identity in every checkpoint could guard against accidentally
reusing offsets after topic recreation. Multiple workers would need exclusive
partition ownership with fencing against stale writers. For additional
external effects, write an outbox row in the database transaction and require
idempotent downstream handling. Kafka transactions alone cannot make a
separate PostgreSQL commit atomic.
