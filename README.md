# Streaming Data Pipeline

| Student | Value |
| --- | --- |
| Full name | Talib Abilov |
| Student ID | M2026200726 |
| Student ID modulo 3 | 0 |
| Tumbling window | 30 seconds |
| Allowed lateness | 10 seconds |

This project simulates temperature sensors, replays out-of-order readings
through Apache Kafka and stores per-sensor counts and averages in PostgreSQL.
A separate Pandas program recomputes the results from the saved input.

[Design decisions](docs/design.md) · [Measurements](docs/measurements.md) · [Assignment checklist](docs/checklist.md)

## Architecture

```mermaid
flowchart LR
    S[Seeded simulator] --> G[generated.jsonl]
    S --> F[Delay and corrupt selected readings]
    F --> R[replay.jsonl]
    R --> P[Python producer]
    P --> K[Kafka KRaft / 3 partitions]
    K --> C[Consumer and validator]
    C --> W[Event-time windows]
    W --> DB[(PostgreSQL 17)]
    C -->|Invalid records and checkpoints| DB
    DB -->|After commit| O[Commit Kafka offset]
    O --> K
    R --> V[Independent Pandas verifier]
    DB --> V
```

Python 3.12 runs the simulator, confluent-kafka clients, manual aggregation,
Psycopg 3 persistence and Pandas checks. Docker Compose runs Kafka 3.9.1
in KRaft mode and PostgreSQL 17. Pytest and GitHub Actions cover regression tests.

## Quick start

Install Docker Desktop with Linux containers or Docker Engine with Compose v2.
The examples use PowerShell from the repository root. The Docker path requires
no host Python installation. Use a fresh Compose project for each experiment.
For an existing checkout with prior runs, use the isolated setup under
[Integration and crash tests](#integration-and-crash-tests-powershell).

```powershell
if (!(Test-Path .env)) { Copy-Item .env.example .env }
```

Set a private, nonempty `POSTGRES_PASSWORD` in the ignored `.env`.
For a quick run set `PLAYBACK_SPEED=0`. This changes pacing only. At the
default 1×, publishing the default 600 messages takes about ten minutes.
Keep the other defaults for the reference results. On native Linux give
container UID 10001 write access to the host replay directory.

```powershell
docker compose config --quiet
docker compose up -d
docker compose wait producer consumer
docker compose ps -a
docker compose logs migrate producer consumer
```

`docker compose up` runs the same stack with attached logs. On a fresh
installation Compose builds the shared application image. After editing
Python sources, use `docker compose up --build` in a fresh experiment.
Expect healthy Kafka and PostgreSQL and exit code 0 from migrate, producer
and consumer. A successful default replay has 579 accepted readings,
15 late readings, six dead letters, 120 closed windows and three completed
partitions. The next offsets are 201 on each partition. Verify with

```powershell
docker compose build tools
docker compose run --rm --no-deps tools
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group temperature-processor
```

Use your configured group in the last command if it differs. Expect zero
mismatches and zero lag. Stop with `docker compose stop`. A second full
startup can append another replay, so restart only the consumer for recovery.

## Configuration and storage

Compose reads `.env`. Set `POSTGRES_DB`, `POSTGRES_USER` and
`POSTGRES_PASSWORD` before initializing a fresh volume. A local SQL client
uses those credentials and the host endpoint below. Containers receive
their connection settings from Compose. `REPLAY_HOST_DIR` defaults to
`./data/replays`. `KAFKA_GROUP_ID` defaults to `temperature-processor`.
The assigned window and lateness constants live in `simulator.py` and the
SQL constraints. WINDOW_SECONDS and ALLOWED_LATENESS_SECONDS in .env
document the assignment and do not override those constants.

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

The consumer claims each valid ID once and updates the result
and checkpoint in the same transaction before committing Kafka offsets.
Keys alone cannot prevent double counting on an unconditional aggregate update.
The SQL checks assume the assigned 30/10 settings. Changing these values
requires a schema migration.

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
The verifier parses the raw JSON and ignores fault labels. Kafka only guarantees order within a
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
Only kind `end` sets this header. The consumer recognizes the
header before ordinary validation, finalizes that partition's windows, persists
completion and finishes after all three markers, including empty partitions.
Use a fresh topic for a distinct experiment.

### PowerShell commands

With Kafka running, generate twice and compare the two sets of SHA-256 hashes.
Generation replaces both local files. Archive them first if needed.

```powershell
docker compose run --rm --no-deps producer generate
Get-FileHash data/replays/*.jsonl
docker compose run --rm --no-deps producer generate
Get-FileHash data/replays/*.jsonl
# In a fresh experiment with Kafka running, choose one playback mode
docker compose run --rm --no-deps producer publish
docker compose run --rm --no-deps -e PLAYBACK_SPEED=0 producer publish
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
row remains unchanged. The caller owns the transaction and subsequent
offset commit.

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
these fields. The transactional consumer checks event uniqueness
before applying a reading and adopts the candidate only after database commit.
This in-memory implementation retains finalized windows for the whole replay.

## Transactional consumer and recovery

The consumer runs `python -m streaming_pipeline.consumer` from the same image
as the producer. Compose waits for broker and database health, migration
success and producer startup. The consumer waits for all three topic leaders.
KAFKA_GROUP_ID defaults to temperature-processor. Use a dedicated group.
The consumer reads KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC and libpq variables
PGHOST, PGDATABASE, PGUSER and PGPASSWORD supplied by Compose.

### Transaction and offset ordering

1. Manually assign unfinished partitions to one process. A PostgreSQL session
   advisory lock prevents a second cooperating consumer using the same schema.
   Automatic Kafka commits and automatic offset storage are disabled.
2. Require contiguous offsets within each partition. Older offsets are already
   covered by the durable checkpoint. For a new record, open one transaction.
3. Claim a valid UUID and Kafka coordinates in processed_events. A duplicate
   advances only the checkpoint. New readings update changed window counts,
   sums and closure flags or create a late_events row. Invalid messages go to
   dead_letters, keyed by coordinates. Republishing invalid bytes at a new
   offset creates a distinct row. Markers finalize only their partition.
4. Write next offset, maximum event time, watermark and completion flag to
   consumer_state in that transaction. The expected previous offset protects
   against stale updates. Adopt the candidate snapshot only after COMMIT.
5. Commit offset + 1 synchronously for that partition. A failed database
   transaction never triggers a Kafka commit. On database disconnect, uncertain
   commit or Kafka commit failure the process stops. Restart just the consumer
   with `docker compose run --rm --no-deps consumer` while services are healthy.

At restart, restore all aggregates and partition checkpoints. Check the
group offsets and retained Kafka offset ranges before any repair. If Kafka
lags, commit the verified database position and resume there. This includes
a crash on the final marker. Completed partitions need no further polling.
If Kafka is ahead, a checkpoint is outside retention or offsets have gaps,
stop and investigate the topic and database pairing. Never silently skip data.
A missing end marker leaves the consumer waiting.

Kafka delivery is **at least once**. PostgreSQL effects are idempotent under
these assumptions. One non-compacted, append-only replay topic with contiguous
offsets, fixed sensor routing, stable UUIDs, a dedicated consumer group and
a matching database schema belong to one experiment. Keep the topic and
database together across restarts. Never recreate a topic under an existing
checkpoint. Starting the producer again appends another stream after the
markers. The consumer stops at the first valid end on each partition.
For a separate experiment use a new Compose project with fresh volumes,
different host ports, a separate REPLAY_HOST_DIR and a fresh group.

## Independent verification and throughput

After the producer and consumer exit successfully, build the optional tools
image from the local application image. These commands use Docker only.

```powershell
docker compose build tools
docker compose run --rm --no-deps tools python -m scripts.verify
docker compose run --rm --no-deps tools python -m pytest -p no:cacheprovider -q tests/unit
```

The verifier reads `data/replays/replay.jsonl` in arrival order and queries
the matching database in a read-only transaction. Use one isolated replay
starting at offset zero with no records after each partition's end marker.
The verifier reconstructs the control header from the envelope and ignores
fault labels. It checks routing, UUIDs, validity, duplicates, partition time
and late arrivals independently, then groups accepted values with Pandas.
It reports both summaries and up to 20 mismatch examples. Exit status 0
means a match. Differences return 1. Window counts and decimal sums must
match exactly. Averages allow 1e-14 °C for division rounding.

Median consumer throughput was **186.18 data messages/s** for 600 messages
and **176.33 data messages/s** for 10,000 messages. These rates include malformed and late data messages. The consumer
timer runs from first delivery through the final marker commit, with the
backlog already published. All six trials matched the verifier and ended
with zero lag. See [measurements](docs/measurements.md) for individual
timings, environment, limitations and isolated reproduction instructions.
The [machine-readable results](docs/benchmark.json) include replay hashes.

```powershell
docker compose run --rm --no-deps tools python -m scripts.benchmark --sizes 600 10000 --runs 3 --seed 42
```

Each trial creates a new topic, group and schema. Use the disposable project
in the measurements guide to keep the test resources separate.


## Tests

### Integration and crash tests (PowerShell)

The pull request and main-branch workflow runs `python -m pytest -q tests/unit`
with Python 3.12 and read-only repository permissions, without services. For live
checks use a disposable Compose project with default simulation settings
and unused ports. The following starts an independent broker and database
and writes under the ignored replay directory. Run these commands together
in a new PowerShell session. Wait for producer and consumer exit 0.

```powershell
$env:COMPOSE_PROJECT_NAME = "recovery" + [guid]::NewGuid().ToString("N")
$env:REPLAY_HOST_DIR = "./data/replays/$env:COMPOSE_PROJECT_NAME"
$env:POSTGRES_PORT = "25434"
$env:KAFKA_PORT = "29094"
$env:PLAYBACK_SPEED = "0"
docker compose build producer
docker compose up -d
docker compose wait producer consumer
docker compose ps -a
docker compose build tools
docker compose run --rm --no-deps tools
docker compose run --rm --no-deps -e CHECK_REPLAY=1 -e CHECK_RECOVERY=1 tools python -m pytest -p no:cacheprovider -q -s --tb=short tests
docker compose stop
```

CHECK_REPLAY compares the saved input with Kafka without committing offsets
and tests dead letters in a rolled-back temporary table. CHECK_RECOVERY
creates unique test schemas, topics and groups and leaves them in the test
volumes for inspection. It requires database schema creation privileges.
The subprocess failpoint TEST_CRASH_AFTER_DB_COMMIT is disabled by default.
Tests set it to accepted, late, invalid, end or final to exit with code 86
after PostgreSQL commits and before Kafka commits. On restart the tests
compare windows, processed IDs, late events, dead letters and checkpoints
with an uninterrupted replay, ignoring experiment names and wall-clock
audit times. The recovery fixture also checks arithmetic with simulator
labels. The independent Pandas verifier ignores those labels.

## Optional local Python setup (PowerShell)

From the project directory with Python 3.12 installed, run

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,verify]"
.\.venv\Scripts\python.exe -c "import streaming_pipeline"
```

## Known limitations

- Single broker, local plaintext listeners and replication factor one provide
  no broker failover. Use this setup on a trusted development machine.
- One consumer owns the schema. It keeps closed windows in memory and commits
  synchronously per record. Throughput varies with storage and scheduling.
- Each experiment assumes one complete, contiguous replay starting at offset
  zero and stable partition routing. Recovery depends on the matching database,
  topic and group. Missing end markers leave the consumer waiting.
- The verifier checks the simulator's UTF-8 JSONL format. Arbitrary binary
  Kafka input is covered separately by validation and database tests.

## Repository guide

- [Application](src/streaming_pipeline/) and [schema](db/migrations/001_initial.sql)
- [Verification and benchmarks](scripts/) and [measured results](docs/benchmark.json)
- [Unit tests](tests/unit/), [integration tests](tests/integration/) and [CI](.github/workflows/ci.yml)
- Generated replay files and local credentials stay outside version control.
