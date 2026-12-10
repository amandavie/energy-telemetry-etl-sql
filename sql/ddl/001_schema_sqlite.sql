-- =============================================================================
-- Energy Telemetry Data Warehouse & Data Quality Schema (SQLite 3.35+)
-- Mirrors 001_schema_postgres.sql for zero-dependency local runs and CI tests.
-- =============================================================================

PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS etl_pipeline_runs (
    run_id            TEXT    PRIMARY KEY,
    source_file       TEXT    NOT NULL,
    source_checksum   TEXT    NOT NULL,
    status            TEXT    NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    started_at_utc    TEXT    NOT NULL,
    finished_at_utc   TEXT,
    rows_extracted    INTEGER NOT NULL DEFAULT 0 CHECK (rows_extracted >= 0),
    rows_valid        INTEGER NOT NULL DEFAULT 0 CHECK (rows_valid >= 0),
    rows_quarantined  INTEGER NOT NULL DEFAULT 0 CHECK (rows_quarantined >= 0),
    rows_deduplicated INTEGER NOT NULL DEFAULT 0 CHECK (rows_deduplicated >= 0),
    rows_loaded       INTEGER NOT NULL DEFAULT 0 CHECK (rows_loaded >= 0),
    dq_pass_rate_pct  REAL    CHECK (dq_pass_rate_pct BETWEEN 0 AND 100),
    error_message     TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_runs_started_at
    ON etl_pipeline_runs (started_at_utc DESC);

CREATE TABLE IF NOT EXISTS dim_asset (
    asset_id            TEXT    PRIMARY KEY,
    asset_name          TEXT    NOT NULL,
    asset_type          TEXT    NOT NULL CHECK (
        asset_type IN ('OFFSHORE_WIND', 'HYDRO', 'SOLAR', 'INDUSTRIAL_LOAD', 'BATTERY_STORAGE')
    ),
    region              TEXT    NOT NULL,
    rated_capacity_mw   REAL    NOT NULL CHECK (rated_capacity_mw > 0),
    operator_name       TEXT    NOT NULL,
    commissioning_year  INTEGER NOT NULL CHECK (commissioning_year BETWEEN 1950 AND 2100),
    updated_at_utc      TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dim_asset_type_region
    ON dim_asset (asset_type, region);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key         INTEGER PRIMARY KEY,
    recorded_at_utc  TEXT    NOT NULL UNIQUE,
    calendar_date    TEXT    NOT NULL,
    year_num         INTEGER NOT NULL,
    quarter_num      INTEGER NOT NULL CHECK (quarter_num BETWEEN 1 AND 4),
    month_num        INTEGER NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    day_of_month     INTEGER NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    hour_of_day      INTEGER NOT NULL CHECK (hour_of_day BETWEEN 0 AND 23),
    day_of_week      INTEGER NOT NULL CHECK (day_of_week BETWEEN 0 AND 6),
    is_weekend       INTEGER NOT NULL CHECK (is_weekend IN (0, 1)),
    tariff_period    TEXT    NOT NULL CHECK (tariff_period IN ('OFF_PEAK', 'MID_PEAK', 'PEAK'))
);

CREATE INDEX IF NOT EXISTS idx_dim_time_calendar_date
    ON dim_time (calendar_date);

CREATE TABLE IF NOT EXISTS fact_energy_telemetry (
    asset_id             TEXT    NOT NULL REFERENCES dim_asset (asset_id),
    time_key             INTEGER NOT NULL REFERENCES dim_time (time_key),
    recorded_at_utc      TEXT    NOT NULL,
    generation_mwh       REAL    NOT NULL CHECK (generation_mwh >= 0),
    consumption_mwh      REAL    NOT NULL CHECK (consumption_mwh >= 0),
    net_energy_mwh       REAL    NOT NULL,
    capacity_factor_pct  REAL    NOT NULL CHECK (capacity_factor_pct >= 0),
    grid_frequency_hz    REAL    NOT NULL,
    ambient_temp_c       REAL    NOT NULL,
    wind_speed_ms        REAL,
    sensor_status        TEXT    NOT NULL CHECK (sensor_status IN ('ONLINE', 'DEGRADED', 'MAINTENANCE')),
    is_curtailed         INTEGER NOT NULL DEFAULT 0 CHECK (is_curtailed IN (0, 1)),
    load_run_id          TEXT    NOT NULL REFERENCES etl_pipeline_runs (run_id),
    loaded_at_utc        TEXT    NOT NULL,
    PRIMARY KEY (asset_id, time_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_telemetry_recorded_at
    ON fact_energy_telemetry (recorded_at_utc DESC);

CREATE INDEX IF NOT EXISTS idx_fact_telemetry_time_key
    ON fact_energy_telemetry (time_key);

CREATE TABLE IF NOT EXISTS dq_quarantine_telemetry (
    quarantine_id      TEXT    PRIMARY KEY,
    run_id             TEXT    NOT NULL REFERENCES etl_pipeline_runs (run_id),
    source_file        TEXT    NOT NULL,
    source_row_number  INTEGER NOT NULL CHECK (source_row_number >= 1),
    asset_id           TEXT,
    recorded_at_raw    TEXT,
    rule_codes         TEXT    NOT NULL,
    failure_reasons    TEXT    NOT NULL,
    raw_payload_json   TEXT    NOT NULL,
    quarantined_at_utc TEXT    NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_run_id
    ON dq_quarantine_telemetry (run_id);

-- Compatible analytical views for SQLite
CREATE VIEW IF NOT EXISTS vw_daily_asset_performance AS
SELECT
    t.calendar_date,
    a.asset_id,
    a.asset_name,
    a.asset_type,
    a.region,
    COUNT(*)                                        AS observation_hours,
    ROUND(SUM(f.generation_mwh), 3)                 AS total_generation_mwh,
    ROUND(SUM(f.consumption_mwh), 3)                AS total_consumption_mwh,
    ROUND(SUM(f.net_energy_mwh), 3)                 AS total_net_energy_mwh,
    ROUND(AVG(f.capacity_factor_pct), 2)            AS avg_capacity_factor_pct,
    ROUND(AVG(f.grid_frequency_hz), 3)              AS avg_grid_frequency_hz,
    SUM(CASE WHEN f.is_curtailed = 1 THEN 1 ELSE 0 END) AS curtailed_hours
FROM fact_energy_telemetry AS f
INNER JOIN dim_asset AS a ON a.asset_id = f.asset_id
INNER JOIN dim_time  AS t ON t.time_key = f.time_key
GROUP BY t.calendar_date, a.asset_id, a.asset_name, a.asset_type, a.region;

CREATE VIEW IF NOT EXISTS vw_hourly_grid_balance AS
SELECT
    t.time_key,
    t.recorded_at_utc,
    t.calendar_date,
    t.hour_of_day,
    t.tariff_period,
    COUNT(DISTINCT f.asset_id)                      AS reporting_assets,
    ROUND(SUM(f.generation_mwh), 3)                 AS grid_generation_mwh,
    ROUND(SUM(f.consumption_mwh), 3)                AS grid_consumption_mwh,
    ROUND(SUM(f.net_energy_mwh), 3)                 AS grid_net_balance_mwh,
    ROUND(AVG(f.grid_frequency_hz), 3)              AS avg_grid_frequency_hz
FROM fact_energy_telemetry AS f
INNER JOIN dim_time AS t ON t.time_key = f.time_key
GROUP BY t.time_key, t.recorded_at_utc, t.calendar_date, t.hour_of_day, t.tariff_period;

CREATE VIEW IF NOT EXISTS vw_dq_failure_summary AS
SELECT
    q.rule_codes,
    COALESCE(q.asset_id, 'UNKNOWN')                 AS asset_id,
    COUNT(*)                                        AS quarantined_records,
    MIN(q.quarantined_at_utc)                       AS first_seen_utc,
    MAX(q.quarantined_at_utc)                       AS last_seen_utc
FROM dq_quarantine_telemetry AS q
GROUP BY q.rule_codes, COALESCE(q.asset_id, 'UNKNOWN');
