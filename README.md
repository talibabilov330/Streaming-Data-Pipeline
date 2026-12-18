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
docker compose up -d
docker compose ps -a
docker compose logs migrate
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
No producer or consumer runs yet.

```powershell
docker build -t streaming-pipeline:local .
docker run --rm streaming-pipeline:local python -c "import confluent_kafka, psycopg, streaming_pipeline"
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
