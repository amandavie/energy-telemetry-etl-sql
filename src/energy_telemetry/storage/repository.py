"""Idempotent SQL data access layer for Star Schema, Quarantine, and Audit tables."""

from __future__ import annotations

import math
from collections.abc import Hashable, Mapping
from datetime import datetime
from typing import Any

from sqlalchemy import text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from energy_telemetry.domain.exceptions import DatabaseLoadError
from energy_telemetry.domain.models import PipelineRunSummary, QuarantinedRecord, RunStatus
from energy_telemetry.transform.dimensional import DimensionalTables

_INSERT_RUN_SQL = text(
    """
    INSERT INTO etl_pipeline_runs (
        run_id, source_file, source_checksum, status, started_at_utc
    )
    VALUES (
        :run_id, :source_file, :source_checksum, :status, :started_at_utc
    )
    """
)

_UPDATE_RUN_SQL = text(
    """
    UPDATE etl_pipeline_runs
    SET status            = :status,
        finished_at_utc   = :finished_at_utc,
        rows_extracted    = :rows_extracted,
        rows_valid        = :rows_valid,
        rows_quarantined  = :rows_quarantined,
        rows_deduplicated = :rows_deduplicated,
        rows_loaded       = :rows_loaded,
        dq_pass_rate_pct  = :dq_pass_rate_pct,
        error_message     = :error_message
    WHERE run_id = :run_id
    """
)

_UPSERT_DIM_ASSET_SQL = text(
    """
    INSERT INTO dim_asset (
        asset_id, asset_name, asset_type, region,
        rated_capacity_mw, operator_name, commissioning_year, updated_at_utc
    )
    VALUES (
        :asset_id, :asset_name, :asset_type, :region,
        :rated_capacity_mw, :operator_name, :commissioning_year, :updated_at_utc
    )
    ON CONFLICT (asset_id) DO UPDATE SET
        asset_name         = EXCLUDED.asset_name,
        asset_type         = EXCLUDED.asset_type,
        region             = EXCLUDED.region,
        rated_capacity_mw  = EXCLUDED.rated_capacity_mw,
        operator_name      = EXCLUDED.operator_name,
        commissioning_year = EXCLUDED.commissioning_year,
        updated_at_utc     = EXCLUDED.updated_at_utc
    """
)

_UPSERT_DIM_TIME_SQL = text(
    """
    INSERT INTO dim_time (
        time_key, recorded_at_utc, calendar_date, year_num, quarter_num,
        month_num, day_of_month, hour_of_day, day_of_week, is_weekend, tariff_period
    )
    VALUES (
        :time_key, :recorded_at_utc, :calendar_date, :year_num, :quarter_num,
        :month_num, :day_of_month, :hour_of_day, :day_of_week, :is_weekend, :tariff_period
    )
    ON CONFLICT (time_key) DO NOTHING
    """
)

_UPSERT_FACT_TELEMETRY_SQL = text(
    """
    INSERT INTO fact_energy_telemetry (
        asset_id, time_key, recorded_at_utc, generation_mwh, consumption_mwh,
        net_energy_mwh, capacity_factor_pct, grid_frequency_hz, ambient_temp_c,
        wind_speed_ms, sensor_status, is_curtailed, load_run_id, loaded_at_utc
    )
    VALUES (
        :asset_id, :time_key, :recorded_at_utc, :generation_mwh, :consumption_mwh,
        :net_energy_mwh, :capacity_factor_pct, :grid_frequency_hz, :ambient_temp_c,
        :wind_speed_ms, :sensor_status, :is_curtailed, :load_run_id, :loaded_at_utc
    )
    ON CONFLICT (asset_id, time_key) DO UPDATE SET
        recorded_at_utc     = EXCLUDED.recorded_at_utc,
        generation_mwh      = EXCLUDED.generation_mwh,
        consumption_mwh     = EXCLUDED.consumption_mwh,
        net_energy_mwh      = EXCLUDED.net_energy_mwh,
        capacity_factor_pct = EXCLUDED.capacity_factor_pct,
        grid_frequency_hz   = EXCLUDED.grid_frequency_hz,
        ambient_temp_c      = EXCLUDED.ambient_temp_c,
        wind_speed_ms       = EXCLUDED.wind_speed_ms,
        sensor_status       = EXCLUDED.sensor_status,
        is_curtailed        = EXCLUDED.is_curtailed,
        load_run_id         = EXCLUDED.load_run_id,
        loaded_at_utc       = EXCLUDED.loaded_at_utc
    """
)

_UPSERT_QUARANTINE_SQL = text(
    """
    INSERT INTO dq_quarantine_telemetry (
        quarantine_id, run_id, source_file, source_row_number, asset_id,
        recorded_at_raw, rule_codes, failure_reasons, raw_payload_json, quarantined_at_utc
    )
    VALUES (
        :quarantine_id, :run_id, :source_file, :source_row_number, :asset_id,
        :recorded_at_raw, :rule_codes, :failure_reasons, :raw_payload_json, :quarantined_at_utc
    )
    ON CONFLICT (quarantine_id) DO UPDATE SET
        run_id             = EXCLUDED.run_id,
        rule_codes         = EXCLUDED.rule_codes,
        failure_reasons    = EXCLUDED.failure_reasons,
        raw_payload_json   = EXCLUDED.raw_payload_json,
        quarantined_at_utc = EXCLUDED.quarantined_at_utc
    """
)


def _sanitize_param_dict(row: Mapping[Hashable, Any]) -> dict[str, Any]:
    """Convert pandas NaN float sentinels to SQL NULL (`None`) before parameter binding."""
    cleaned: dict[str, Any] = {}
    for key, value in row.items():
        str_key = str(key)
        if isinstance(value, float) and math.isnan(value):
            cleaned[str_key] = None
        else:
            cleaned[str_key] = value
    return cleaned


class TelemetryRepository:
    """Executes atomic, idempotent writes and analytical reads against PostgreSQL/SQLite."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def start_run(
        self,
        run_id: str,
        source_file: str,
        source_checksum: str,
        started_at_utc: datetime,
    ) -> None:
        """Record the start of an ETL batch in `etl_pipeline_runs`."""
        try:
            with self._engine.begin() as conn:
                conn.execute(
                    _INSERT_RUN_SQL,
                    {
                        "run_id": run_id,
                        "source_file": source_file,
                        "source_checksum": source_checksum,
                        "status": RunStatus.RUNNING.value,
                        "started_at_utc": started_at_utc.isoformat(),
                    },
                )
        except SQLAlchemyError as exc:
            raise DatabaseLoadError(f"Failed to register pipeline run '{run_id}': {exc}") from exc

    def finish_run(self, summary: PipelineRunSummary) -> None:
        """Update the audit row with final counts, DQ pass rate, and terminal status."""
        try:
            with self._engine.begin() as conn:
                conn.execute(
                    _UPDATE_RUN_SQL,
                    {
                        "run_id": summary.run_id,
                        "status": summary.status.value,
                        "finished_at_utc": summary.finished_at_utc.isoformat(),
                        "rows_extracted": summary.rows_extracted,
                        "rows_valid": summary.rows_valid,
                        "rows_quarantined": summary.rows_quarantined,
                        "rows_deduplicated": summary.rows_deduplicated,
                        "rows_loaded": summary.rows_loaded,
                        "dq_pass_rate_pct": summary.dq_pass_rate_pct,
                        "error_message": summary.error_message,
                    },
                )
        except SQLAlchemyError as exc:
            raise DatabaseLoadError(
                f"Failed to finalize pipeline run '{summary.run_id}': {exc}"
            ) from exc

    def save_quarantined_records(
        self,
        quarantined_records: list[QuarantinedRecord],
        run_id: str,
        source_file: str,
        quarantined_at_utc: datetime,
    ) -> int:
        """Persist quarantined records idempotently (even if the batch fails the DQ gate)."""
        if not quarantined_records:
            return 0

        params = [
            {
                "quarantine_id": item.quarantine_id,
                "run_id": run_id,
                "source_file": source_file,
                "source_row_number": item.source_row_number,
                "asset_id": item.asset_id,
                "recorded_at_raw": item.recorded_at_raw,
                "rule_codes": ",".join(item.rule_codes),
                "failure_reasons": " | ".join(item.failure_reasons),
                "raw_payload_json": item.raw_payload_json,
                "quarantined_at_utc": quarantined_at_utc.isoformat(),
            }
            for item in quarantined_records
        ]

        try:
            with self._engine.begin() as conn:
                conn.execute(_UPSERT_QUARANTINE_SQL, params)
            return len(params)
        except SQLAlchemyError as exc:
            raise DatabaseLoadError(f"Failed to persist quarantined records: {exc}") from exc

    def load_star_schema_and_quarantine(
        self,
        tables: DimensionalTables,
        quarantined_records: list[QuarantinedRecord],
        run_id: str,
        source_file: str,
        loaded_at_utc: datetime,
    ) -> int:
        """Atomically upsert Star Schema tables (`dim_*`, `fact_*`) and quarantine rows."""
        asset_rows = [_sanitize_param_dict(r) for r in tables.dim_asset.to_dict(orient="records")]
        time_rows = [_sanitize_param_dict(r) for r in tables.dim_time.to_dict(orient="records")]
        fact_rows = [
            _sanitize_param_dict(r) for r in tables.fact_energy_telemetry.to_dict(orient="records")
        ]
        quarantine_rows = [
            {
                "quarantine_id": item.quarantine_id,
                "run_id": run_id,
                "source_file": source_file,
                "source_row_number": item.source_row_number,
                "asset_id": item.asset_id,
                "recorded_at_raw": item.recorded_at_raw,
                "rule_codes": ",".join(item.rule_codes),
                "failure_reasons": " | ".join(item.failure_reasons),
                "raw_payload_json": item.raw_payload_json,
                "quarantined_at_utc": loaded_at_utc.isoformat(),
            }
            for item in quarantined_records
        ]

        try:
            with self._engine.begin() as conn:
                if asset_rows:
                    conn.execute(_UPSERT_DIM_ASSET_SQL, asset_rows)
                if time_rows:
                    conn.execute(_UPSERT_DIM_TIME_SQL, time_rows)
                if fact_rows:
                    conn.execute(_UPSERT_FACT_TELEMETRY_SQL, fact_rows)
                if quarantine_rows:
                    conn.execute(_UPSERT_QUARANTINE_SQL, quarantine_rows)
            return len(fact_rows)
        except SQLAlchemyError as exc:
            raise DatabaseLoadError(
                f"Atomic Star Schema load failed for run '{run_id}': {exc}"
            ) from exc

    def fetch_operational_report(self) -> dict[str, Any]:
        """Query analytical views and audit logs to return a portfolio summary."""
        try:
            with self._engine.connect() as conn:
                recent_runs = [
                    dict(row)
                    for row in conn.execute(
                        text(
                            """
                            SELECT run_id, status, started_at_utc, rows_extracted,
                                   rows_valid, rows_quarantined, rows_deduplicated,
                                   rows_loaded, dq_pass_rate_pct
                            FROM etl_pipeline_runs
                            ORDER BY started_at_utc DESC
                            LIMIT 5
                            """
                        )
                    ).mappings()
                ]

                asset_summary = [
                    dict(row)
                    for row in conn.execute(
                        text(
                            """
                            SELECT asset_id, asset_type, region,
                                   SUM(observation_hours)              AS total_hours,
                                   ROUND(SUM(total_generation_mwh), 2) AS generation_mwh,
                                   ROUND(SUM(total_consumption_mwh), 2) AS consumption_mwh,
                                   ROUND(SUM(total_net_energy_mwh), 2) AS net_energy_mwh,
                                   ROUND(AVG(avg_capacity_factor_pct), 2) AS avg_cf_pct
                            FROM vw_daily_asset_performance
                            GROUP BY asset_id, asset_type, region
                            ORDER BY generation_mwh DESC
                            """
                        )
                    ).mappings()
                ]

                dq_summary = [
                    dict(row)
                    for row in conn.execute(
                        text(
                            """
                            SELECT rule_codes,
                                   SUM(quarantined_records) AS total_violations
                            FROM vw_dq_failure_summary
                            GROUP BY rule_codes
                            ORDER BY total_violations DESC
                            """
                        )
                    ).mappings()
                ]

                return {
                    "recent_runs": recent_runs,
                    "asset_summary": asset_summary,
                    "dq_summary": dq_summary,
                }
        except SQLAlchemyError as exc:
            raise DatabaseLoadError(f"Failed to query operational report: {exc}") from exc
