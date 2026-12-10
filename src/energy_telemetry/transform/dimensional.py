"""Dimensional modeling layer transforming validated telemetry into Star Schema tables."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pandas as pd

from energy_telemetry.domain.models import AssetMetadata, TariffPeriod, TelemetryRecord


@dataclass(frozen=True)
class DimensionalTables:
    """Prepared Star Schema tables ready for idempotent database upserts."""

    dim_asset: pd.DataFrame
    dim_time: pd.DataFrame
    fact_energy_telemetry: pd.DataFrame


def compute_time_key(recorded_at_utc: datetime) -> int:
    """Compute a deterministic Kimball-style hourly smart key (`YYYYMMDDHH`)."""
    return int(recorded_at_utc.strftime("%Y%m%d%H"))


def classify_tariff_period(hour_of_day: int, day_of_week: int) -> TariffPeriod:
    """Classify an hourly UTC slot into Nordic-style electricity tariff buckets.

    - Weekend (Saturday=5, Sunday=6) or night hours (00:00-05:59): OFF_PEAK
    - Weekday morning (07:00-10:59) or evening (17:00-20:59): PEAK
    - Remaining weekday daytime/shoulder hours: MID_PEAK
    """
    if day_of_week >= 5 or hour_of_day < 6:
        return TariffPeriod.OFF_PEAK
    if (7 <= hour_of_day <= 10) or (17 <= hour_of_day <= 20):
        return TariffPeriod.PEAK
    return TariffPeriod.MID_PEAK


def build_dimensional_tables(
    valid_records: list[TelemetryRecord],
    asset_catalog: dict[str, AssetMetadata],
    load_run_id: str,
    loaded_at_utc: datetime,
) -> DimensionalTables:
    """Transform validated telemetry into `dim_asset`, `dim_time`, and `fact_energy_telemetry`."""
    loaded_iso = loaded_at_utc.isoformat()

    dim_asset_rows: list[dict[str, Any]] = [
        {
            "asset_id": asset.asset_id,
            "asset_name": asset.asset_name,
            "asset_type": asset.asset_type.value,
            "region": asset.region,
            "rated_capacity_mw": round(asset.rated_capacity_mw, 3),
            "operator_name": asset.operator_name,
            "commissioning_year": asset.commissioning_year,
            "updated_at_utc": loaded_iso,
        }
        for asset in sorted(asset_catalog.values(), key=lambda a: a.asset_id)
    ]
    dim_asset_df = pd.DataFrame(dim_asset_rows)

    if not valid_records:
        empty_dim_time = pd.DataFrame(
            columns=[
                "time_key",
                "recorded_at_utc",
                "calendar_date",
                "year_num",
                "quarter_num",
                "month_num",
                "day_of_month",
                "hour_of_day",
                "day_of_week",
                "is_weekend",
                "tariff_period",
            ]
        )
        empty_fact = pd.DataFrame(
            columns=[
                "asset_id",
                "time_key",
                "recorded_at_utc",
                "generation_mwh",
                "consumption_mwh",
                "net_energy_mwh",
                "capacity_factor_pct",
                "grid_frequency_hz",
                "ambient_temp_c",
                "wind_speed_ms",
                "sensor_status",
                "is_curtailed",
                "load_run_id",
                "loaded_at_utc",
            ]
        )
        return DimensionalTables(
            dim_asset=dim_asset_df,
            dim_time=empty_dim_time,
            fact_energy_telemetry=empty_fact,
        )

    raw_df = pd.DataFrame(
        [
            {
                "asset_id": r.asset_id,
                "recorded_at_dt": r.recorded_at_utc,
                "generation_mwh": r.generation_mwh,
                "consumption_mwh": r.consumption_mwh,
                "grid_frequency_hz": r.grid_frequency_hz,
                "ambient_temp_c": r.ambient_temp_c,
                "wind_speed_ms": r.wind_speed_ms,
                "sensor_status": r.sensor_status.value,
                "is_curtailed": r.is_curtailed,
                "rated_capacity_mw": asset_catalog[r.asset_id].rated_capacity_mw,
            }
            for r in valid_records
        ]
    )

    # Build unique hourly timestamps for dim_time
    unique_timestamps = sorted({r.recorded_at_utc for r in valid_records})
    dim_time_rows: list[dict[str, Any]] = []
    for ts in unique_timestamps:
        day_of_week = ts.weekday()
        hour_of_day = ts.hour
        dim_time_rows.append(
            {
                "time_key": compute_time_key(ts),
                "recorded_at_utc": ts.isoformat(),
                "calendar_date": ts.date().isoformat(),
                "year_num": ts.year,
                "quarter_num": ((ts.month - 1) // 3) + 1,
                "month_num": ts.month,
                "day_of_month": ts.day,
                "hour_of_day": hour_of_day,
                "day_of_week": day_of_week,
                "is_weekend": day_of_week >= 5,
                "tariff_period": classify_tariff_period(hour_of_day, day_of_week).value,
            }
        )
    dim_time_df = pd.DataFrame(dim_time_rows)

    # Vectorized derived KPI calculations for fact_energy_telemetry
    fact_df = pd.DataFrame(
        {
            "asset_id": raw_df["asset_id"],
            "time_key": [compute_time_key(r.recorded_at_utc) for r in valid_records],
            "recorded_at_utc": [r.recorded_at_utc.isoformat() for r in valid_records],
            "generation_mwh": raw_df["generation_mwh"].round(4),
            "consumption_mwh": raw_df["consumption_mwh"].round(4),
            "net_energy_mwh": (raw_df["generation_mwh"] - raw_df["consumption_mwh"]).round(4),
            "capacity_factor_pct": (
                (raw_df["generation_mwh"] / raw_df["rated_capacity_mw"]) * 100.0
            ).round(2),
            "grid_frequency_hz": raw_df["grid_frequency_hz"].round(3),
            "ambient_temp_c": raw_df["ambient_temp_c"].round(2),
            "wind_speed_ms": [
                None if r.wind_speed_ms is None else round(r.wind_speed_ms, 2)
                for r in valid_records
            ],
            "sensor_status": raw_df["sensor_status"],
            "is_curtailed": raw_df["is_curtailed"].astype(bool),
            "load_run_id": load_run_id,
            "loaded_at_utc": loaded_iso,
        }
    )

    return DimensionalTables(
        dim_asset=dim_asset_df,
        dim_time=dim_time_df,
        fact_energy_telemetry=fact_df,
    )
