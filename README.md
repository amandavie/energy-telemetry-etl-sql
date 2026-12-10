# Energy Telemetry ETL & Data Quality Pipeline (`energy-telemetry-etl-sql`)

A modular, production-style **ETL and Data Quality pipeline** in Python 3.11+ and SQL (PostgreSQL 16 / SQLite) designed around Nordic / North Sea energy telemetry operations (offshore wind, pumped hydro, utility solar, industrial smelter load, and grid-scale battery storage).

The project demonstrates clean backend and data engineering practices: strict Pydantic schema contracts, a physical-plausibility Data Quality (DQ) rules engine with dead-letter quarantining, deterministic dimensional modeling (Star Schema), idempotent `UPSERT` loads, structured logging, Dockerized PostgreSQL deployment, and automated CI verification.

---

## Problem Overview

Industrial SCADA and IoT energy telemetry feeds frequently suffer from real-world operational faults:
- Duplicate packets delivered during gateway retries or network partitions.
- Physically impossible readings (negative generation, output exceeding rated turbine capacity, 50 Hz synchronous grid excursions, or sensor temperature spikes).
- Non-hourly timestamps, unknown asset identifiers, or malformed payloads.

Silently dropping bad rows destroys auditability; failing the entire pipeline on a single corrupt sensor blocks downstream grid analytics. This pipeline solves both problems by:
1. Validating every record against strict schema and physical domain rules.
2. Routing invalid rows to an immutable, replayable **Quarantine table** (`dq_quarantine_telemetry`) with structured rule codes and raw JSON payloads.
3. Enforcing a configurable **Data Quality Gate** (`ETL_MAX_QUARANTINE_RATIO`) that halts fact loading if batch corruption spikes abnormally, while still persisting quarantine forensics.
4. Loading clean, deduplicated hourly readings idempotently into a **Star Schema** (`dim_asset`, `dim_time`, `fact_energy_telemetry`) with full run-level lineage (`etl_pipeline_runs`).

---

## Architecture

```mermaid
flowchart LR
    GEN["Deterministic Generator<br/>(seed=42, CSV / JSONL)"] --> EXT["Extractor<br/>(Schema Check + SHA-256)"]
    EXT --> DQ["Data Quality Engine<br/>(Pydantic + Physical Rules + Dedup)"]

    DQ -- "Invalid Rows" --> Q["dq_quarantine_telemetry<br/>(Dead-Letter Forensics)"]
    DQ -- "Quarantine Ratio > Threshold" --> GATE["Quality Gate Failure<br/>(Audit Status = FAILED)"]
    DQ -- "Valid & Deduplicated" --> TR["Dimensional Transform<br/>(pandas KPIs & Smart Keys)"]

    TR --> WH["Atomic Idempotent Load<br/>(ON CONFLICT DO UPDATE)"]
    WH --> STAR["Star Schema<br/>dim_asset · dim_time · fact_energy_telemetry"]
    WH --> AUD["etl_pipeline_runs<br/>(Lineage & DQ Pass Rate)"]
    STAR --> VIEWS["Analytical SQL Views & Queries<br/>(Capacity Factor, Grid Balance, DQ KPIs)"]
```

### Package Layout

| Layer | Module Path | Responsibility |
| :--- | :--- | :--- |
| **Config** | `src/energy_telemetry/config/` | Typed `pydantic-settings` configuration (`ETL_*` env vars) and `structlog` JSON/console logging. |
| **Domain** | `src/energy_telemetry/domain/` | Pydantic domain schemas (`TelemetryRecord`, `AssetMetadata`, `PipelineRunSummary`) and explicit exception hierarchy. |
| **Ingestion** | `src/energy_telemetry/ingestion/` | Reference North Sea/Rogaland asset catalog, deterministic synthetic generator, and CSV/JSONL extractor with SHA-256 fingerprinting. |
| **Quality** | `src/energy_telemetry/quality/` | Modular DQ rules engine, deterministic deduplication (last-write-wins), and quarantine record builder. |
| **Transform** | `src/energy_telemetry/transform/` | `pandas` dimensional modeling (`time_key`, Nordic tariff buckets, `net_energy_mwh`, `capacity_factor_pct`). |
| **Storage** | `src/energy_telemetry/storage/` | SQLAlchemy 2.0 engine factory, SQL DDL bootstrapper, and atomic `ON CONFLICT` repository. |
| **Pipeline** | `src/energy_telemetry/pipeline/` | End-to-end orchestrator managing run context (`run_id`), transactions, quality gating, and failure recording. |
| **CLI** | `src/energy_telemetry/cli/` | `energy-etl` entrypoint (`generate`, `init-db`, `run`, `report`). |
| **SQL** | `sql/ddl/` & `sql/analytics/` | Dialect-clean PostgreSQL 16 & SQLite DDL, reporting views, and curated analytical KPI queries. |

---

## Dimensional Data Model (Star Schema)

```mermaid
erDiagram
    dim_asset ||--o{ fact_energy_telemetry : "describes"
    dim_time ||--o{ fact_energy_telemetry : "indexes_hour"
    etl_pipeline_runs ||--o{ fact_energy_telemetry : "loads"
    etl_pipeline_runs ||--o{ dq_quarantine_telemetry : "audits"

    dim_asset {
        varchar asset_id PK
        varchar asset_name
        varchar asset_type
        varchar region
        numeric rated_capacity_mw
        varchar operator_name
        int commissioning_year
    }

    dim_time {
        int time_key PK "YYYYMMDDHH"
        timestamptz recorded_at_utc UK
        date calendar_date
        int hour_of_day
        boolean is_weekend
        varchar tariff_period "OFF_PEAK | MID_PEAK | PEAK"
    }

    fact_energy_telemetry {
        varchar asset_id PK, FK
        int time_key PK, FK
        numeric generation_mwh
        numeric consumption_mwh
        numeric net_energy_mwh
        numeric capacity_factor_pct
        numeric grid_frequency_hz
        numeric ambient_temp_c
        numeric wind_speed_ms
        varchar sensor_status
        boolean is_curtailed
        varchar load_run_id FK
    }

    dq_quarantine_telemetry {
        varchar quarantine_id PK "Deterministic SHA-256"
        varchar run_id FK
        int source_row_number
        varchar asset_id
        text rule_codes
        text failure_reasons
        text raw_payload_json
    }

    etl_pipeline_runs {
        varchar run_id PK
        text source_file
        varchar source_checksum
        varchar status "RUNNING | SUCCEEDED | FAILED"
        int rows_extracted
        int rows_valid
        int rows_quarantined
        int rows_deduplicated
        int rows_loaded
        numeric dq_pass_rate_pct
    }
```

### Data Quality Rules Catalog

| Rule Code | Validation Scope | Behavior on Failure |
| :--- | :--- | :--- |
| `DQ_SCHEMA_INVALID` | Pydantic types, finite floats (no `NaN`/`Inf`), UTC timestamp, valid `sensor_status` | Quarantined |
| `DQ_UNKNOWN_ASSET` | Referential integrity against `dim_asset` master catalog | Quarantined |
| `DQ_TIMESTAMP_NOT_HOURLY` | Reading must align to top-of-hour (`HH:00:00 UTC`) | Quarantined |
| `DQ_NEGATIVE_GENERATION` | `generation_mwh >= 0` | Quarantined |
| `DQ_NEGATIVE_CONSUMPTION` | `consumption_mwh >= 0` | Quarantined |
| `DQ_CAPACITY_OVERDRIVE` | `generation_mwh <= rated_capacity_mw * 1.05` | Quarantined |
| `DQ_GRID_FREQ_OUT_OF_RANGE` | Synchronous Nordic/EU grid frequency within `[49.0, 51.0] Hz` | Quarantined |
| `DQ_AMBIENT_TEMP_OUT_OF_RANGE` | Sensor temperature within `[-45.0, 60.0] °C` | Quarantined |
| `DQ_WIND_SPEED_INVALID` | Required for `OFFSHORE_WIND`, bounded within `[0.0, 55.0] m/s` | Quarantined |
| Natural-Key Deduplication | `(asset_id, recorded_at_utc)` within a batch | Last-write-wins; counted in `rows_deduplicated` |

---

## Quick Start

### Option 1: Docker Compose + PostgreSQL 16 (Recommended)

No local Python setup or external API keys required.

```bash
# 1. Start PostgreSQL 16 (automatically applies sql/ddl/001_schema_postgres.sql and views)
docker compose up -d postgres

# 2. Generate 7 days of reproducible telemetry (seed=42, 5% faults, 2% duplicates)
docker compose --profile run run --rm etl generate --days 7 --seed 42 --output /app/data/telemetry_sample.csv

# 3. Execute the ETL pipeline into PostgreSQL
docker compose --profile run run --rm etl run --input /app/data/telemetry_sample.csv

# 4. Inspect portfolio KPIs and DQ summary
docker compose --profile run run --rm etl report

# 5. Re-run the same batch to verify idempotency (fact & quarantine counts stay constant)
docker compose --profile run run --rm etl run --input /app/data/telemetry_sample.csv

# Tear down containers and volumes
docker compose down -v
```

### Option 2: Local Python Environment (SQLite or PostgreSQL)

Requires Python 3.11+.

```bash
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1

pip install -e ".[dev]"

# Run full local workflow using default SQLite database (data/energy_telemetry.db)
energy-etl init-db
energy-etl generate --days 7 --seed 42 --output data/telemetry_sample.csv
energy-etl run --input data/telemetry_sample.csv
energy-etl report
```

To target a local or Dockerized PostgreSQL instance from your host shell:

```bash
export ETL_DATABASE_URL="postgresql+psycopg://telemetry:telemetry@localhost:5432/energy_telemetry"
energy-etl init-db
energy-etl run --input data/telemetry_sample.csv
```

---

## Example Analytical SQL Queries

Curated analytical queries live in [`sql/analytics/002_kpi_queries.sql`](sql/analytics/002_kpi_queries.sql).

### Rolling 24-Hour Capacity Factor by Renewable Asset

```sql
WITH hourly_metrics AS (
    SELECT
        a.asset_id,
        a.asset_type,
        t.recorded_at_utc,
        f.generation_mwh,
        f.capacity_factor_pct,
        AVG(f.capacity_factor_pct) OVER (
            PARTITION BY a.asset_id
            ORDER BY t.recorded_at_utc
            ROWS BETWEEN 23 PRECEDING AND CURRENT ROW
        ) AS rolling_24h_capacity_factor_pct
    FROM fact_energy_telemetry AS f
    INNER JOIN dim_asset AS a ON a.asset_id = f.asset_id
    INNER JOIN dim_time  AS t ON t.time_key = f.time_key
    WHERE a.asset_type IN ('OFFSHORE_WIND', 'HYDRO', 'SOLAR')
)
SELECT
    asset_id,
    asset_type,
    recorded_at_utc,
    ROUND(generation_mwh, 2)                  AS generation_mwh,
    ROUND(capacity_factor_pct, 2)             AS hourly_cf_pct,
    ROUND(rolling_24h_capacity_factor_pct, 2) AS rolling_24h_cf_pct
FROM hourly_metrics
ORDER BY asset_id, recorded_at_utc DESC
LIMIT 20;
```

### Peak vs Off-Peak Grid Balance & Frequency Deviation

```sql
SELECT
    t.tariff_period,
    COUNT(*)                                         AS total_readings,
    ROUND(SUM(f.generation_mwh), 2)                  AS total_generation_mwh,
    ROUND(SUM(f.consumption_mwh), 2)                 AS total_consumption_mwh,
    ROUND(SUM(f.net_energy_mwh), 2)                  AS net_balance_mwh,
    ROUND(AVG(ABS(f.grid_frequency_hz - 50.000)), 4) AS avg_freq_deviation_hz
FROM fact_energy_telemetry AS f
INNER JOIN dim_time AS t ON t.time_key = f.time_key
GROUP BY t.tariff_period
ORDER BY net_balance_mwh DESC;
```

You can run any SQL file directly against the Docker PostgreSQL container:

```bash
docker compose exec -T postgres psql -U telemetry -d energy_telemetry < sql/analytics/002_kpi_queries.sql
```

---

## Running Tests & Quality Checks

```bash
# Lint and formatting check
ruff check src tests
ruff format --check src tests

# Static type check
mypy src

# Unit + end-to-end integration tests with coverage
pytest --cov=energy_telemetry --cov-report=term-missing
```

GitHub Actions (`.github/workflows/ci.yml`) automatically runs `ruff`, `mypy`, `pytest` (SQLite integration), and an end-to-end PostgreSQL 16 smoke test on every push and pull request.

---

## Technical Decisions & Trade-offs

1. **Quarantine Table + Quality Gate vs. Fail-Fast Pipeline**
   - *Decision:* Invalid rows are isolated into `dq_quarantine_telemetry` (preserving the raw JSON payload and violated rule codes) while clean rows continue—unless the batch quarantine ratio exceeds `ETL_MAX_QUARANTINE_RATIO` (default `25%`), in which case the run fails after saving quarantine forensics.
   - *Trade-off:* Slightly more storage and schema complexity compared to a simple fail-fast script, but reflects real industrial SCADA reality where isolated sensor glitches must not blind grid operators while systemic upstream breakage still triggers an alert.

2. **Composite Natural Key `(asset_id, time_key)` + `ON CONFLICT DO UPDATE` for Idempotency**
   - *Decision:* Both `fact_energy_telemetry` and `dq_quarantine_telemetry` use deterministic primary keys (`(asset_id, time_key)` and SHA-256 `quarantine_id`, respectively) with parameterized SQL `ON CONFLICT` upserts inside a single transaction.
   - *Trade-off:* Assumes hourly grain per asset and overwrites prior readings on late-arriving corrections (Type 1 behavior on facts). If historical meter revisions require immutable bitemporal versioning, a `valid_from`/`is_current` or append-only event log table would be layered upstream.

3. **Explicit Versioned SQL DDL + SQLAlchemy Core vs. ORM**
   - *Decision:* Database schemas and analytical views are maintained as explicit, reviewable SQL files (`sql/ddl/` and `sql/analytics/`), while Python executes parameterized SQLAlchemy Core statements.
   - *Trade-off:* Requires maintaining parallel PostgreSQL and SQLite DDL files, but makes constraints, indexes, window functions, and `ON CONFLICT` semantics transparent to SQL reviewers and DBAs without ORM abstraction leakage.

4. **`pandas` vs. `polars` for Transformations**
   - *Decision:* `pandas` is used for vectorized dimensional derivations and KPI calculations, paired with Pydantic row validation for fine-grained per-record error reporting.
   - *Trade-off:* For single-node batches in the tens to hundreds of thousands of rows, `pandas` offers universal ecosystem familiarity and low friction. For multi-million-row high-frequency (1 Hz) telemetry streams, migrating the validation and transform steps to `polars` (or Spark/DuckDB) would yield significantly lower memory overhead and faster vectorized execution.

5. **Dual SQLite + PostgreSQL Testing Strategy**
   - *Decision:* Fast unit and integration tests run against ephemeral per-test SQLite databases with foreign keys enforced, while CI additionally spins up a real `postgres:16-alpine` service container to verify PostgreSQL-native DDL, views, and `psycopg` execution.
   - *Trade-off:* Keeps local `pytest` feedback loops sub-second without requiring Docker for unit work, while preventing SQL dialect drift from reaching `main`.
