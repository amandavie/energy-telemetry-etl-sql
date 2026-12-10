-- =============================================================================
-- Analytical Reporting Views (PostgreSQL 16+)
-- Executed automatically on Docker startup and via `energy-etl init-db`.
-- =============================================================================

CREATE OR REPLACE VIEW vw_daily_asset_performance AS
SELECT
    t.calendar_date,
    a.asset_id,
    a.asset_name,
    a.asset_type,
    a.region,
    COUNT(*)                                            AS observation_hours,
    ROUND(SUM(f.generation_mwh), 3)                     AS total_generation_mwh,
    ROUND(SUM(f.consumption_mwh), 3)                    AS total_consumption_mwh,
    ROUND(SUM(f.net_energy_mwh), 3)                     AS total_net_energy_mwh,
    ROUND(AVG(f.capacity_factor_pct), 2)                AS avg_capacity_factor_pct,
    ROUND(AVG(f.grid_frequency_hz), 3)                  AS avg_grid_frequency_hz,
    SUM(CASE WHEN f.is_curtailed THEN 1 ELSE 0 END)     AS curtailed_hours
FROM fact_energy_telemetry AS f
INNER JOIN dim_asset AS a ON a.asset_id = f.asset_id
INNER JOIN dim_time  AS t ON t.time_key = f.time_key
GROUP BY t.calendar_date, a.asset_id, a.asset_name, a.asset_type, a.region;

CREATE OR REPLACE VIEW vw_hourly_grid_balance AS
SELECT
    t.time_key,
    t.recorded_at_utc,
    t.calendar_date,
    t.hour_of_day,
    t.tariff_period,
    COUNT(DISTINCT f.asset_id)                          AS reporting_assets,
    ROUND(SUM(f.generation_mwh), 3)                     AS grid_generation_mwh,
    ROUND(SUM(f.consumption_mwh), 3)                    AS grid_consumption_mwh,
    ROUND(SUM(f.net_energy_mwh), 3)                     AS grid_net_balance_mwh,
    ROUND(AVG(f.grid_frequency_hz), 3)                  AS avg_grid_frequency_hz
FROM fact_energy_telemetry AS f
INNER JOIN dim_time AS t ON t.time_key = f.time_key
GROUP BY t.time_key, t.recorded_at_utc, t.calendar_date, t.hour_of_day, t.tariff_period;

CREATE OR REPLACE VIEW vw_dq_failure_summary AS
SELECT
    q.rule_codes,
    COALESCE(q.asset_id, 'UNKNOWN')                     AS asset_id,
    COUNT(*)                                            AS quarantined_records,
    MIN(q.quarantined_at_utc)                           AS first_seen_utc,
    MAX(q.quarantined_at_utc)                           AS last_seen_utc
FROM dq_quarantine_telemetry AS q
GROUP BY q.rule_codes, COALESCE(q.asset_id, 'UNKNOWN');
