# Streaming Data Pipeline

**Full name** [Your full name]  
**Student ID** [Your student ID]

This university project will replay temperature readings through Apache Kafka
(KRaft), aggregate them in Python and store results in PostgreSQL. An independent
Pandas script will verify the results.

Student ID modulo 3 is 0. Each sensor uses 30-second tumbling windows in UTC
event time with 10 seconds of allowed lateness.

## Phase 1

The repository contains package metadata, configuration examples and an empty
test structure. Services, processing logic and tests are planned for later phases.

## Local setup (PowerShell)

From the project directory with Python 3.12 installed, run

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -e ".[dev,verify]"
.\.venv\Scripts\python.exe -c "import streaming_pipeline"
```

Copy `.env.example` to `.env` for local configuration and fill in the blank
database password before starting services in Phase 2. Keep `.env` private.
The scaffold does not load these settings yet.

## Layout

- `src/streaming_pipeline/` contains the Python package.
- `tests/unit/` and `tests/integration/` separate isolated tests from service tests.
- `data/replays/` holds generated replay files ignored by Git.
- `docs/` will hold the design document.
