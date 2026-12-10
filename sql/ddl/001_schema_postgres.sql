-- =============================================================================
-- Energy Telemetry Data Warehouse & Data Quality Schema (PostgreSQL 16+)
-- Dimensional Star Schema + Pipeline Audit + Quarantine Table
-- =============================================================================

-- 1. Pipeline execution audit log
CREATE TABLE IF NOT EXISTS etl_pipeline_runs (
    run_id            VARCHAR(36)   PRIMARY KEY,
    source_file       TEXT          NOT NULL,
    source_checksum   VARCHAR(64)   NOT NULL,
    status            VARCHAR(20)   NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
    started_at_utc    TIMESTAMPTZ   NOT NULL,
    finished_at_utc   TIMESTAMPTZ,
    rows_extracted    INTEGER       NOT NULL DEFAULT 0 CHECK (rows_extracted >= 0),
    rows_valid        INTEGER       NOT NULL DEFAULT 0 CHECK (rows_valid >= 0),
    rows_quarantined  INTEGER       NOT NULL DEFAULT 0 CHECK (rows_quarantined >= 0),
    rows_deduplicated INTEGER       NOT NULL DEFAULT 0 CHECK (rows_deduplicated >= 0),
    rows_loaded       INTEGER       NOT NULL DEFAULT 0 CHECK (rows_loaded >= 0),
    dq_pass_rate_pct  NUMERIC(5, 2) CHECK (dq_pass_rate_pct BETWEEN 0 AND 100),
    error_message     TEXT
);

CREATE INDEX IF NOT EXISTS idx_etl_runs_started_at
    ON etl_pipeline_runs (started_at_utc DESC);

CREATE INDEX IF NOT EXISTS idx_etl_runs_checksum
    ON etl_pipeline_runs (source_checksum);

-- 2. Conformed Asset Dimension
CREATE TABLE IF NOT EXISTS dim_asset (
    asset_id            VARCHAR(64)   PRIMARY KEY,
    asset_name          VARCHAR(120)  NOT NULL,
    asset_type          VARCHAR(32)   NOT NULL CHECK (
        asset_type IN ('OFFSHORE_WIND', 'HYDRO', 'SOLAR', 'INDUSTRIAL_LOAD', 'BATTERY_STORAGE')
    ),
    region              VARCHAR(64)   NOT NULL,
    rated_capacity_mw   NUMERIC(10,3) NOT NULL CHECK (rated_capacity_mw > 0),
    operator_name       VARCHAR(100)  NOT NULL,
    commissioning_year  INTEGER       NOT NULL CHECK (commissioning_year BETWEEN 1950 AND 2100),
    updated_at_utc      TIMESTAMPTZ   NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dim_asset_type_region
    ON dim_asset (asset_type, region);

-- 3. Conformed Hourly Time Dimension (UTC)
CREATE TABLE IF NOT EXISTS dim_time (
    time_key         INTEGER      PRIMARY KEY, -- YYYYMMDDHH smart key
    recorded_at_utc  TIMESTAMPTZ  NOT NULL UNIQUE,
    calendar_date    DATE         NOT NULL,
    year_num         INTEGER      NOT NULL,
    quarter_num      INTEGER      NOT NULL CHECK (quarter_num BETWEEN 1 AND 4),
    month_num        INTEGER      NOT NULL CHECK (month_num BETWEEN 1 AND 12),
    day_of_month     INTEGER      NOT NULL CHECK (day_of_month BETWEEN 1 AND 31),
    hour_of_day      INTEGER      NOT NULL CHECK (hour_of_day BETWEEN 0 AND 23),
    day_of_week      INTEGER      NOT NULL CHECK (day_of_week BETWEEN 0 AND 6), -- 0 = Monday
    is_weekend       BOOLEAN      NOT NULL,
    tariff_period    VARCHAR(16)  NOT NULL CHECK (tariff_period IN ('OFF_PEAK', 'MID_PEAK', 'PEAK'))
);

CREATE INDEX IF NOT EXISTS idx_dim_time_calendar_date
    ON dim_time (calendar_date);

-- 4. Fact Table: Validated Hourly Energy Telemetry
-- Composite PK (asset_id, time_key) guarantees deterministic idempotent upserts.
CREATE TABLE IF NOT EXISTS fact_energy_telemetry (
    asset_id             VARCHAR(64)   NOT NULL REFERENCES dim_asset (asset_id),
    time_key             INTEGER       NOT NULL REFERENCES dim_time (time_key),
    recorded_at_utc      TIMESTAMPTZ   NOT NULL,
    generation_mwh       NUMERIC(12,4) NOT NULL CHECK (generation_mwh >= 0),
    consumption_mwh      NUMERIC(12,4) NOT NULL CHECK (consumption_mwh >= 0),
    net_energy_mwh       NUMERIC(12,4) NOT NULL,
    capacity_factor_pct  NUMERIC(6, 2) NOT NULL CHECK (capacity_factor_pct >= 0),
    grid_frequency_hz    NUMERIC(6, 3) NOT NULL,
    ambient_temp_c       NUMERIC(6, 2) NOT NULL,
    wind_speed_ms        NUMERIC(6, 2),
    sensor_status        VARCHAR(24)   NOT NULL CHECK (sensor_status IN ('ONLINE', 'DEGRADED', 'MAINTENANCE')),
    is_curtailed         BOOLEAN       NOT NULL DEFAULT FALSE,
    load_run_id          VARCHAR(36)   NOT NULL REFERENCES etl_pipeline_runs (run_id),
    loaded_at_utc        TIMESTAMPTZ   NOT NULL,
    PRIMARY KEY (asset_id, time_key)
);

CREATE INDEX IF NOT EXISTS idx_fact_telemetry_recorded_at
    ON fact_energy_telemetry (recorded_at_utc DESC);

CREATE INDEX IF NOT EXISTS idx_fact_telemetry_time_key
    ON fact_energy_telemetry (time_key);

CREATE INDEX IF NOT EXISTS idx_fact_telemetry_load_run
    ON fact_energy_telemetry (load_run_id);

-- 5. Data Quality Quarantine Table (dead-letter store for invalid records)
CREATE TABLE IF NOT EXISTS dq_quarantine_telemetry (
    quarantine_id      VARCHAR(64) PRIMARY KEY,
    run_id             VARCHAR(36) NOT NULL REFERENCES etl_pipeline_runs (run_id),
    source_file        TEXT        NOT NULL,
    source_row_number  INTEGER     NOT NULL CHECK (source_row_number >= 1),
    asset_id           VARCHAR(64),
    recorded_at_raw    TEXT,
    rule_codes         TEXT        NOT NULL,
    failure_reasons    TEXT        NOT NULL,
    raw_payload_json   TEXT        NOT NULL,
    quarantined_at_utc TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_run_id
    ON dq_quarantine_telemetry (run_id);

CREATE INDEX IF NOT EXISTS idx_dq_quarantine_asset_id
    ON dq_quarantine_telemetry (asset_id);
