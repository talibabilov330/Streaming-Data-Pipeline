# Streaming Data Pipeline

Talib Abilov
M2026200726

This university project will replay temperature readings through Apache Kafka
(KRaft), aggregate them in Python and store results in PostgreSQL. An independent
Pandas script will verify the results.

Student ID modulo 3 is 0. Each sensor uses 30-second tumbling windows in UTC
event time with 10 seconds of allowed lateness.

## Docker setup (PowerShell)

Start Docker Desktop with Linux containers. From the project root, create
a local configuration once. Set POSTGRES_PASSWORD to a unique random value
in .env before starting the services. Keep the file private.

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
# Edit .env if the password is blank.
docker compose config --quiet
docker compose up -d --build
docker compose ps -a
docker compose logs migrate producer
```

Use `docker compose up` for attached logs. Expect healthy kafka and postgres
services and a migrate container that exits with code 0 after COMMIT.
The one-shot migration waits for PostgreSQL and runs even on an existing
database. To rerun it or inspect tables, use

```powershell
docker compose run --rm migrate
docker compose exec postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "\dt"'
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --list
```

| Service | Inside Compose | Host default |
| --- | --- | --- |
| Kafka | kafka:29092 | 127.0.0.1:9092 |
| PostgreSQL | postgres:5432 | 127.0.0.1:5432 |

Change KAFKA_PORT or POSTGRES_PORT in .env for host port conflicts.
The single KRaft broker also acts as controller on private port 9093.
Plaintext listeners and replication factor one are for local development.
PostgreSQL reads the initial database, user and password on first volume
initialization. Editing .env later does not rotate an existing password.

`docker compose restart postgres kafka` restarts the services.
`docker compose down` removes containers and keeps postgres_data and kafka_data.
Avoid the -v flag if you need the data. Use the same Compose project name
when starting again to reuse the volumes.

### Database

`db/migrations/001_initial.sql` runs in one transaction. IF NOT EXISTS
preserves existing tables and indexes. Future schema changes need new
migrations and an update to the migrate command.

- **window_aggregates** stores count and sum per sensor and aligned 30-second
  UTC window. PostgreSQL derives the average. A partial index covers open windows.
- **processed_events** tracks valid event IDs, including late events, and
  enforces uniqueness of Kafka topic, partition and offset.
- **dead_letters** uses Kafka coordinates because invalid messages can lack IDs.
  It preserves the original bytes, including invalid UTF-8, and a reason.
- **late_events** references a processed ID and records the watermark at rejection.
- **consumer_state** stores the next offset, maximum event time, watermark and
  replay completion per topic partition for one logical consumer group.
  During replay the watermark is maximum event time minus 10 seconds.
  A window closes when its exclusive end is at or before the watermark.
  Each sensor must stay on one partition. Keep the partition count stable.

The future consumer must claim each valid ID once and update the result
and checkpoint in the same transaction before committing Kafka offsets.
Keys alone cannot prevent double counting on an unconditional aggregate update.
The SQL checks assume the assigned 30/10 settings. Changing these values
requires a schema migration.

### Python image

The shared image installs runtime dependencies and prints the Python version.
Compose overrides the image entrypoint to run the producer.

```powershell
docker build -t streaming-pipeline:local .
docker run --rm streaming-pipeline:local python -c "import confluent_kafka, psycopg, streaming_pipeline"
```

## Simulate and replay

`docker compose up --build` waits for Kafka health, creates or checks the
topic in the producer process, writes both files and publishes once. Check
`docker compose ps -a` for producer exit 0 and `docker compose logs producer`
for the JSON delivery summary. A failed topic check, incomplete flush or
delivery failure exits nonzero. The producer is a one-shot job. Starting
it again appends another replay, including another set of end markers.

### Source and configuration

The simulator visits sensors in round-robin order with a daily temperature
cycle, sensor-specific baseline and seeded Gaussian noise in degrees Celsius.
Each JSON event has a deterministic UUIDv5 `event_id` derived from seed,
sensor and timestamp, a UTC ISO 8601 `event_timestamp` ending in Z, a string
`sensor_id` such as `sensor-001` and numeric `temperature`.

| .env setting | Default | Meaning |
| --- | --- | --- |
| SENSOR_COUNT | 6 | Number of sensors |
| EVENT_COUNT | 600 | Total readings before faults |
| START_TIME | 2026-01-01T00:00:00Z | First UTC reading |
| EVENT_INTERVAL_SECONDS | 1 | Time between successive readings across all sensors |
| RANDOM_SEED | 42 | Controls readings and fault selection |
| LATE_EVENT_RATE | 0.05 | Fraction held back |
| MALFORMED_EVENT_RATE | 0.01 | Fraction corrupted |
| PLAYBACK_SPEED | 1 | Real time, 10 for 10x, 0 for no throttling |
| KAFKA_TOPIC | temperature-readings | Fixed layout checked on each publish |

### Kafka and replay format

Three partitions allow up to three independent partition workers and split
the default six sensors evenly. One replica matches the single broker.
The producer uses the UTF-8 sensor ID as key and explicitly maps its
one-based numeric suffix minus one modulo three to a partition.
Topic auto-creation is disabled. Existing topics with a different partition
or replica count fail initialization. Avoid manually changing the layout.

`data/replays/generated.jsonl` holds clean readings and
`data/replays/replay.jsonl` holds publish order. Each line is a JSON object
with `key`, `partition`, `payload` and diagnostic `kind`. Decode the outer JSON
once and encode the payload string directly as UTF-8 to recover the bytes.
Do not reserialize the inner JSON. For Pandas use
`pd.read_json(path, lines=True, convert_dates=False)` and retain row order.
Independently validate payloads and track partition timestamps instead of
using fault labels as ground truth. Kafka only guarantees order within a
partition. Producer idempotence protects retries within a session. Explicit
replays can deliver the same IDs again.

Fault quotas round up. Disjoint seeded selections remove a closing brace or
the temperature field and move valid readings behind later valid records on
their partition. The defaults delay 15 by at most 10 seconds and 15 by at
least 40 seconds, guaranteeing closure under the 30/10 rule. Timestamps and
keys remain intact. Infeasible delay schedules raise an error. For short
smoke tests set both fault rates to zero.

After all data acknowledgements, one null-key marker per partition carries
the Kafka header `replay-end=1` (ASCII) and payload `{"type":"end_of_replay"}`.
Only kind `end` sets this header. The future consumer should recognize the
header before validation, finalize that partition's open windows, persist
completion and finish after all three markers, including empty partitions.
Use a fresh topic for a distinct experiment.

### PowerShell commands

With Kafka running, generate twice and compare the two sets of SHA-256 hashes.
Generation replaces both local files. Archive them first if needed.

```powershell
docker compose run --rm --no-deps producer generate
Get-FileHash data/replays/*.jsonl
docker compose run --rm --no-deps producer generate
Get-FileHash data/replays/*.jsonl
# Publish the saved input without regenerating it
docker compose run --rm producer publish
# Unthrottled replay
docker compose run --rm -e PLAYBACK_SPEED=0 producer publish
# Run unit tests after the optional local setup below
.\.venv\Scripts\python.exe -m pytest tests/unit
```

## Event validation and dead letters

`kafka_records.from_message` preserves the topic, partition, offset, key,
headers and original bytes. Kafka transport errors propagate to the caller.
`validation.classify` takes that raw record and returns an Event, ReplayEnd
or ValidationError. It never polls Kafka, commits offsets or writes to SQL.

| Error code | Rule |
| --- | --- |
| `invalid_marker` | End records require a null key, exactly one header (replay-end with ASCII value 1) and exactly the single-field end object. A reserved end payload without its header also fails. |
| `null_payload` | Ordinary events require a non-null Kafka value. |
| `invalid_utf8` | Decode the original bytes as strict UTF-8. |
| `invalid_json` | Reject broken JSON, duplicate keys and excessive nesting. |
| `invalid_shape` | The top level must be an object. |
| `missing_field` | Require all four event fields. Additional ordinary fields are ignored. |
| `invalid_event_id` | Use a hyphenated UUID string. |
| `invalid_timestamp` | Supply an ISO 8601 calendar date and time with Z or an explicit offset. Valid times are normalized to UTC. |
| `invalid_sensor` | Use sensor- followed by a positive decimal number padded to at least three digits with no extra leading zeros. |
| `invalid_temperature` | Use a finite JSON number representable as a float. Strings, booleans, NaN and infinities fail. |
| `key_mismatch` | Key bytes must equal the UTF-8 sensor ID. |
| `wrong_partition` | Use partitions 0–2 and the documented sensor mapping. |

`dead_letters.insert_dead_letter` accepts a caller-owned Psycopg cursor,
raw record and validation error. It stores the code and reason together
in failure_reason, preserves raw bytes including null versus empty values,
and returns false for a repeated topic, partition and offset. The first
row remains unchanged. The caller owns the transaction and any future
offset commit. No production consumer runs in this phase.

### Validation checks (PowerShell)

With local development dependencies installed, run
`python -m pytest tests/unit`. The live test is opt-in and requires the
default replay file, its matching latest Kafka records and the migrated
database. With the default Compose network and built image, run the full
suite from the project root using

```powershell
docker run --rm --network streaming-data-pipeline_default --env-file .env -e CHECK_REPLAY=1 -e PYTHONPATH=/app/src:/tmp/deps -v "${PWD}/src:/app/src:ro" -v "${PWD}/tests:/app/tests:ro" -v "${PWD}/data/replays:/app/data/replays:ro" streaming-pipeline:local sh -c 'python -m pip install --no-cache-dir -q --target /tmp/deps pytest==8.4.2 && python -m pytest -p no:cacheprovider -q -s tests'
```

The test assigns offsets directly with a unique temporary group, disables
automatic storage and commits, and compares the latest replay on each
partition with the file. It tests duplicate inserts and binary payloads
in a session-local copy of dead_letters and verifies rollback. It does
not launch the producer, change production offsets or clear existing data.

## Event-time windows

`src/streaming_pipeline/windowing.py` assigns each validated reading to a
30-second tumbling window using its UTC event time. Boundaries are multiples
of 30 seconds from the Unix epoch. Each interval includes its start and
excludes its end. A reading at 12:00:30Z belongs to [12:00:30Z, 12:01:00Z).

Each sensor and window has a count, decimal temperature sum and closed flag.
The average is sum divided by count. Updates never reuse a rounded average.
The stable sensor routing keeps all updates for a sensor on one partition.

Each partition tracks its own maximum valid event time. Its watermark is
that maximum minus 10 seconds. A faster partition cannot close windows on
a slower one. Invalid messages leave both values unchanged. A window closes
when its end is at or before the watermark, even if this is the first
reading seen for that window. Closed aggregates stay unchanged. A rejected
reading returns a separate LateEvent with the event, partition, interval
and rejection watermark.

For example, on partition 0 a maximum of 12:00:39Z gives a watermark of
12:00:29Z. A delayed reading for 12:00:04Z still counts because its window
ends at 12:00:30Z. When the maximum reaches 12:00:40Z, the watermark equals
that end and the window closes. A subsequent reading for 12:00:29Z is late.

A valid ReplayEnd closes all remaining windows on its own partition without
changing event time. Empty partitions also require a marker. Repeated markers
have no effect. Further valid readings there return the protocol error
`partition_complete` without changing state. Invalid messages retain their
validation errors. All three partitions must finish before replay completion.
Use one isolated topic and fresh state per experiment.

`apply_record` returns a candidate immutable ReplayState and an outcome.
PartitionState holds the maximum timestamp, watermark, open and closed
aggregates and completion flag. A caller can reconstruct a snapshot from
these fields. The future transactional consumer must check event uniqueness
before applying a reading and adopt the candidate only after database commit.
This in-memory implementation retains finalized windows for the whole replay.

With the default replay file in place, run the offline checks from the
project root using the development environment. These checks need no broker
or database. The replay test skips when the generated file is absent.

```powershell
.\.venv\Scripts\python.exe -m pytest -q -s tests/unit tests/integration/test_window_replay.py
```
## Optional local Python setup (PowerShell)

From the project directory with Python 3.12 installed, run

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,verify]"
.\.venv\Scripts\python.exe -c "import streaming_pipeline"
```

## Layout

- `src/streaming_pipeline/` contains the Python package.
- `tests/unit/` and `tests/integration/` separate isolated tests from service tests.
- `data/replays/` holds generated replay files ignored by Git.
- `docs/` will hold the design document.
