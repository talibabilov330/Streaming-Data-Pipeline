# Assignment compliance checklist

Reviewed on 19 December 2026. The rubric totals **20 points**. Status describes
the evidence available for review. The instructor awards the grade.

Paths below use [src/streaming_pipeline/](../src/streaming_pipeline/) for
application modules and [tests/unit/](../tests/unit/) or
[tests/integration/](../tests/integration/) for test modules.

## Official grading rubric

| Grading category | Points | Implementation | Test or verification evidence | Documentation | Status |
| --- | ---: | --- | --- | --- | --- |
| Working flow from producer to PostgreSQL | 4 | `compose.yaml`, `producer.py`, `consumer.py`, `persistence.py` | Fresh Compose run, 603 deliveries, 594 unique valid IDs and zero lag. `test_live_replay.py` | [Quick start](../README.md#quick-start) | Passed locally |
| Windowed aggregation and late-data handling | 4 | `windowing.py`, `persistence.py` | `test_windowing.py`, `test_window_replay.py`, 579 accepted, 15 late, 120 closed windows | [Event-time windows](../README.md#event-time-windows), [design Q3](design.md) | Passed |
| Safe sink: identical results after killing and restarting the consumer | 4 | `persistence.py`, `consumer.py`, `db/migrations/001_initial.sql` | `test_recovery.py` compares all five tables after five forced exits. See recovery matrix below | [Design Q2 and Q4](design.md) | Passed |
| Validation and dead-letter handling | 2 | `kafka_records.py`, `validation.py`, `dead_letters.py` | `test_validation.py`, `test_live_replay.py`, six exact rows after twelve attempts, binary and null probes | [Validation](../README.md#event-validation-and-dead-letters) | Passed |
| Design document and measurements | 4 | `scripts/verify.py`, `scripts/benchmark.py`, consumer timer | `test_verifier.py`, six verified trials in [benchmark.json](benchmark.json), default verification exit 0 | [Four design answers](design.md), [measurements](measurements.md) | Complete |
| Tests, CI, README and Git history | 2 | `.github/workflows/ci.yml`, `pyproject.toml`, `tests/`, `README.md` | 53 isolated unit tests, 63 full-suite passes, actionlint 1.7.7 exit 0. Local history contains foundation through verification commits and five PR merges | [Tests](../README.md#tests), [setup](../README.md#quick-start) | Locally complete. Final commit, publication and hosted CI pending |
| **Total available** | **20** | | | | |

## Seven functional checks

| Requirement | Implementation | Evidence | Documentation | Status |
| --- | --- | --- | --- | --- |
| 1. Reproducible UTC sensor source | `simulator.py` Settings and generate | `test_simulator.py` checks seed, UUIDs, schema and timing | [Source and configuration](../README.md#source-and-configuration) | Passed |
| 2. Replay, playback speed and keyed Kafka ordering | `__main__.py`, `simulator.py` save/read, `producer.py` initialize/publish | Live records match keys, bytes, offsets and markers in file order per partition. Unthrottled playback exercised | [Kafka and replay format](../README.md#kafka-and-replay-format), [design Q1](design.md) | Passed |
| 3. Deterministic faults and validation | `simulator.py` inject, `validation.py` classify, `dead_letters.py` | 30 of 600 delayed, six malformed. `test_validation.py` covers malformed bursts and routing | [Faults](../README.md#kafka-and-replay-format), [validation](../README.md#event-validation-and-dead-letters) | Passed |
| 4. Manual tumbling aggregation | `windowing.py` bounds and _advance | Boundary, multi-sensor and decimal fixtures in `test_windowing.py`. Independent comparison of all 120 windows | [Windows](../README.md#event-time-windows) | Passed |
| 5. Watermarks, lateness and deterministic completion | `windowing.py` apply_record, `persistence.py` _apply | Equality, independent partitions, repeated markers, late rejection and empty partitions in `test_windowing.py` | [Design Q3](design.md) | Passed |
| 6. Transactional sink, duplicates and restart | `consumer.py` reconcile/process, `persistence.py` restore/persist | `test_consumer.py`, `test_recovery.py` cover rollback, offset ordering, retention gaps and ahead offsets, repeats and restarts | [Consumer and recovery](../README.md#transactional-consumer-and-recovery) | Passed |
| 7. Independent verification and measured throughput | `scripts/verify.py`, `scripts/benchmark.py` | `test_verifier.py` rejects deliberately wrong results, six verified runs at two sizes | [Measurements](measurements.md) | Passed |

## Engineering practices and deliverables

| Practice or deliverable | Implementation | Evidence | Documentation | Status |
| --- | --- | --- | --- | --- |
| Student identity and assigned parameters | README, `simulator.py`, SQL checks | Existing name and ID retained. Modulo 0, 30-second windows, 10-second allowance | [Overview](../README.md) | Present, student to confirm identity |
| Modular typed Python, UTC and logging | `pyproject.toml`, `validation.py`, `windowing.py`, `producer.py`, `consumer.py` | Source review, structured service logs, UTC fixtures, Python 3.12 run | [Architecture](../README.md#architecture) | Passed |
| Single-command deployment and persistent storage | `compose.yaml`, both Dockerfiles and SQL migration | Both healthchecks passed. Named PostgreSQL and Kafka volumes. Repeat migration committed with results intact | [Configuration](../README.md#configuration-and-storage) | Passed |
| Environment configuration and repository hygiene | `.env.example`, `.gitignore`, `.dockerignore` | Ignore rules verified. No tracked private .env, replay data, build caches or local password matches | [Setup](../README.md#quick-start) | Passed local checks |
| Tests and automation | `tests/`, [workflow](../.github/workflows/ci.yml) | Pull requests and main pushes configured. Unit tests require no Kafka or PostgreSQL services | [Test commands](../README.md#tests) | Local checks passed, hosted run pending |
| Documentation, evidence and submission | README, design, measurements, benchmark JSON, this checklist | Design source ranges checked against files. Report retains the Phase 7 figures | [Repository guide](../README.md#repository-guide) | Files ready, student submission pending |

## Acceptance evidence

A separate Compose project used fresh named volumes, an isolated replay
directory, the default seed and data settings, and PLAYBACK_SPEED=0. The
application image was built first. `docker compose up -d` started the stack.
Kafka and PostgreSQL became healthy. The migration, producer and consumer
exited 0. Applying the migration again committed without replacing the data.

- 600 data records plus three markers were acknowledged. No failed or
  unconfirmed deliveries. Next offset 201 and lag 0 on each partition.
- PostgreSQL and Pandas agreed on 594 valid IDs, 579 accepted readings,
  15 late IDs, six dead letters, 120 closed windows, zero open windows,
  all three partitions complete and an accepted temperature sum of 11904.35.
  Verifier exit 0 with no differences.
- The default replay SHA-256 matched the 600-message Phase 7 fixture in
  [benchmark.json](benchmark.json). Unit tests with networking disabled
  passed 53/53. A clean Python 3.12 install of the CI dependencies also
passed all 53 unit tests. The complete suite passed 63/63, including ten integration cases.
- Incorrect database fixtures produce differences and a nonzero verifier
  exit. Replaying all 603 coordinates and injecting valid IDs at new offsets
  left the aggregate snapshot unchanged.

### Recovery matrix

Each process exited 86 after database COMMIT and before the corresponding
Kafka offset commit. Positions below refer to the interrupted partition.

| Interrupted record | Partition | PostgreSQL next | Kafka next before restart | After restart |
| --- | ---: | ---: | ---: | --- |
| First accepted reading | 0 | 1 | Uncommitted | Matched |
| Late reading | 0 | 60 | 59 | Matched |
| Dead letter | 0 | 45 | 44 | Matched |
| First completion marker | 0 | 201 | 200 | Matched |
| Final completion marker | 2 | 201 | 200 | Matched |

Each restart repaired Kafka offsets and matched the uninterrupted five-table
snapshot, excluding experiment names and wall-clock audit timestamps.

## Manual submission steps

Confirm the name and student ID, review the final changes, commit and publish
them using the student's Git workflow, then check the hosted Actions result
and submit the required repository link or archive. Exclude .env and generated
replays. No remote CI result or grade is claimed here.
