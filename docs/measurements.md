# Consumer throughput and independent verification

Measured on 19 December 2026 (Baku time). The unrounded results, UTC start
time, experiment names and SHA-256 replay hashes are in [benchmark.json](benchmark.json).

## Method

I ran a separate Compose project using the default KRaft broker, PostgreSQL
and Python services. After the initial replay finished, I used the same
running broker and server for six consecutive trials. Each trial used a new
three-partition topic with replication factor one, a new consumer group, a
new PostgreSQL schema with migration 001 and a fresh consumer process.

The simulator used six sensors, seed 42, a start time of 2026-01-01T00:00:00Z,
one second of event time per message, 5% delayed readings and 1% malformed
messages. Each size was generated once. All three trials of that size read
the same fault-injected file. The benchmark published the file unthrottled
at speed 0 and waited for acknowledgements before launching the consumer.
This measures processing a backlog. The producer and consumer normally can
overlap during Compose startup.

- **Consumer seconds** use Python's monotonic performance counter in
  `src/streaming_pipeline/consumer.py`, starting when poll returns the first
  record and ending on return from processing the last completion marker,
  including its synchronous Kafka commit. The interval includes intervening
  fetches, validation, PostgreSQL work, commits and marker handling. It
  excludes initial assignment, the wait for the first record and shutdown.
- **Data/s** divides all processed data messages by consumer seconds, including
  malformed and late messages. The three control markers take time but are
  excluded from the numerator. **Valid/s** counts accepted plus late unique
  readings per consumer second. Neither rate measures producer throughput.
- **Publish to exit** uses a separate timer from the call to publish through
  the consumer subprocess exit. It includes publishing, producer flush,
  consumer startup, processing and shutdown. Neither timer includes image
  builds, infrastructure startup, replay generation, topic creation, database
  setup, lag inspection or Pandas verification.
- After each run the benchmark checks the group offsets against the broker's
  high offsets, then runs the independent verifier. Failed checks stop the
  benchmark. Rates below are rounded only for display. Medians use unrounded
  individual rates.

## Environment

Windows host with Docker Desktop, WSL2 Linux x86-64 containers, Docker Engine
24.0.6, Compose v2.23.0-desktop.1, 8 logical CPUs and 7.61 GiB available
to the Docker engine. Kafka 3.9.1, PostgreSQL 17.12, Python 3.12.16,
confluent-kafka 2.16.2, Psycopg 3.3.10 and Pandas 2.3.3. Services shared the
host and used local Docker volumes. CPU and storage were not reserved.

## Measurements

| Data | Valid | Trial | Consumer seconds | Data/s | Valid/s | Publish to exit (s) | Final lag |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 600 | 594 | 1 | 3.918 | 153.14 | 151.61 | 5.249 | 0/0/0 |
| 600 | 594 | 2 | 2.539 | 236.27 | 233.91 | 3.673 | 0/0/0 |
| 600 | 594 | 3 | 3.223 | 186.18 | 184.32 | 4.228 | 0/0/0 |
| 10000 | 9900 | 1 | 56.711 | 176.33 | 174.57 | 58.168 | 0/0/0 |
| 10000 | 9900 | 2 | 64.110 | 155.98 | 154.42 | 65.499 | 0/0/0 |
| 10000 | 9900 | 3 | 47.484 | 210.60 | 208.49 | 48.505 | 0/0/0 |

Median consumer throughput was **186.18 data messages/s** for 600 messages
and **176.33 data messages/s** for 10,000 messages.

## Correctness

`scripts/verify.py` imports no application modules. It parses the JSONL
envelopes in file order, reconstructs only the completion header from kind,
validates the inner payloads and routing, and skips repeated valid UUIDs
before advancing event time. A 30-second UTC window is late if the previous
valid maximum in its partition is at least 40 seconds beyond the window
start. Otherwise the reading enters the Pandas groupby for sensor and window
start. The grouped count and decimal sum yield the mean. Markers finalize
one partition each. The input must be a full single replay from offset zero.

Counts, partition checkpoints, closure flags, valid and late UUID sets,
dead-letter counts, window keys and decimal sums must match exactly. Numeric
readings are converted through the decimal spelling of the parsed float.
PostgreSQL and Python can give different final digits for repeating decimal
division. Only averages allow an absolute difference of 1e-14 °C. The
database read uses one read-only repeatable-read transaction.

Each row below gives the independently calculated results and the matching
PostgreSQL values in every trial of that size. The separate full Compose
replay also matched the 600-message row. All three partitions completed,
zero windows stayed open and all six comparisons returned zero differences.
Final lag above lists partitions 0, 1 and 2 in order.

| Data | Unique valid | Accepted | Late | Dead letters | Finalized windows | Accepted temperature sum |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 600 | 594 | 579 | 15 | 6 | 120 | 11904.35 |
| 10000 | 9900 | 9650 | 250 | 100 | 2004 | 195071.49 |

## Limitations

One consumer processes records serially. A PostgreSQL transaction per record
requires database calls and waits for commit. Synchronous Kafka commits add
a broker round trip per message. Database write latency and the Docker
storage path can affect both. The Python engine retains closed windows and
scans an increasing amount of partition state during updates. Larger replays
can increase CPU and memory use. No stage-level profiling was performed, so
these are possible costs rather than proven causes of the rate differences.

Three sequential trials per size on a shared machine provide a local reference.
Short runs are sensitive to scheduling and cache effects. The median does
not establish sustained capacity, a scaling law or performance on a cluster.

## Potential improvements

Profile database statement time, transaction commit time and Kafka offset
commit time separately. Repeat the trials in randomized order and record
CPU, memory and disk latency alongside throughput. Then compare the current
baseline with small bounded batches and a working set containing only open
windows. Any batching experiment should rerun the five crash checks and
independent verification before comparing rates. These experiments have
not been measured here.


## Reproduction (PowerShell)

From the project root use a private .env configured as described in the
[README](../README.md), default simulation settings, free host ports and
a new PowerShell session. The commands below use a fresh project and save
new measurements to a separate file. Stop only this test project afterward.

```powershell
$env:COMPOSE_PROJECT_NAME = "measurement" + [guid]::NewGuid().ToString("N")
$env:REPLAY_HOST_DIR = "./data/replays/$env:COMPOSE_PROJECT_NAME"
$env:KAFKA_GROUP_ID = "$($env:COMPOSE_PROJECT_NAME)-default"
$env:POSTGRES_PORT = "25436"
$env:KAFKA_PORT = "29096"
$env:PLAYBACK_SPEED = "0"
docker compose up -d --build
docker compose wait producer consumer
docker compose ps -a
docker compose build tools
docker compose run --rm --no-deps tools
docker compose run --rm --no-deps tools python -m scripts.benchmark --sizes 600 10000 --runs 3 --seed 42 --output docs/repeated.json
docker compose stop
```

The benchmark needs topic and schema creation privileges. Test schemas and
topics stay in the project's volumes. Temporary benchmark files disappear
at process exit. Each file can be regenerated with the recorded settings.
