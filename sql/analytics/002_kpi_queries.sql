-- =============================================================================
-- Curated Analytical SQL Queries (PostgreSQL / ANSI SQL)
-- Showcase queries for energy portfolio operations and data quality auditing.
-- =============================================================================

-- 1. Rolling 24-hour capacity factor and generation rank per asset
WITH hourly_metrics AS (
    SELECT
        a.asset_id,
        a.asset_type,
        a.region,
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
    region,
    recorded_at_utc,
    ROUND(generation_mwh, 2)                    AS generation_mwh,
    ROUND(capacity_factor_pct, 2)               AS hourly_cf_pct,
    ROUND(rolling_24h_capacity_factor_pct, 2)   AS rolling_24h_cf_pct
FROM hourly_metrics
ORDER BY asset_id, recorded_at_utc DESC
LIMIT 50;


-- 2. Peak vs Off-Peak net grid balance and frequency stability
SELECT
    t.tariff_period,
    COUNT(*)                                            AS total_readings,
    ROUND(SUM(f.generation_mwh), 2)                     AS total_generation_mwh,
    ROUND(SUM(f.consumption_mwh), 2)                    AS total_consumption_mwh,
    ROUND(SUM(f.net_energy_mwh), 2)                     AS net_balance_mwh,
    ROUND(AVG(ABS(f.grid_frequency_hz - 50.000)), 4)    AS avg_freq_deviation_hz
FROM fact_energy_telemetry AS f
INNER JOIN dim_time AS t ON t.time_key = f.time_key
GROUP BY t.tariff_period
ORDER BY net_balance_mwh DESC;


-- 3. Data Quality observability: quarantine breakdown & pass rate by pipeline run
SELECT
    r.run_id,
    r.status,
    r.started_at_utc,
    r.rows_extracted,
    r.rows_valid,
    r.rows_quarantined,
    r.rows_deduplicated,
    r.dq_pass_rate_pct
FROM etl_pipeline_runs AS r
ORDER BY r.started_at_utc DESC
LIMIT 20;


-- 4. Top Data Quality rule violations across all quarantined telemetry
SELECT
    rule_codes,
    COUNT(*)                                                          AS violation_count,
    ROUND(100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0), 2)     AS pct_of_quarantine
FROM dq_quarantine_telemetry
GROUP BY rule_codes
ORDER BY violation_count DESC;
