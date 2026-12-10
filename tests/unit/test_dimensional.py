"""Unit tests for dimensional Star Schema transformations and KPI calculations."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from energy_telemetry.domain.models import (
    AssetMetadata,
    SensorStatus,
    TariffPeriod,
    TelemetryRecord,
)
from energy_telemetry.transform.dimensional import (
    build_dimensional_tables,
    classify_tariff_period,
    compute_time_key,
)


@pytest.mark.unit
def test_compute_time_key_format() -> None:
    ts = datetime(2026, 3, 15, 9, 0, tzinfo=UTC)
    assert compute_time_key(ts) == 2026031509


@pytest.mark.unit
@pytest.mark.parametrize(
    ("hour", "day_of_week", "expected"),
    [
        (3, 1, TariffPeriod.OFF_PEAK),  # Tuesday night
        (8, 2, TariffPeriod.PEAK),  # Wednesday morning peak
        (14, 2, TariffPeriod.MID_PEAK),  # Wednesday afternoon
        (18, 4, TariffPeriod.PEAK),  # Friday evening peak
        (9, 5, TariffPeriod.OFF_PEAK),  # Saturday morning
        (19, 6, TariffPeriod.OFF_PEAK),  # Sunday evening
    ],
)
def test_classify_tariff_period(hour: int, day_of_week: int, expected: TariffPeriod) -> None:
    assert classify_tariff_period(hour_of_day=hour, day_of_week=day_of_week) == expected


@pytest.mark.unit
def test_build_dimensional_tables_computes_net_energy_and_capacity_factor(
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    ts = datetime(2026, 1, 5, 8, 0, tzinfo=UTC)  # Monday 08:00 UTC (PEAK)
    records = [
        TelemetryRecord(
            source_row_number=1,
            asset_id="NO-STV-WIND-01",  # rated_capacity_mw = 120.0
            recorded_at_utc=ts,
            generation_mwh=90.0,
            consumption_mwh=0.5,
            grid_frequency_hz=50.02,
            ambient_temp_c=5.5,
            wind_speed_ms=12.4,
            sensor_status=SensorStatus.ONLINE,
            is_curtailed=False,
        )
    ]
    tables = build_dimensional_tables(
        valid_records=records,
        asset_catalog=asset_catalog_map,
        load_run_id="run-001",
        loaded_at_utc=ts,
    )

    assert len(tables.dim_asset) == len(asset_catalog_map)
    assert len(tables.dim_time) == 1
    assert tables.dim_time.iloc[0]["time_key"] == 2026010508
    assert tables.dim_time.iloc[0]["tariff_period"] == TariffPeriod.PEAK.value

    fact = tables.fact_energy_telemetry.iloc[0]
    assert fact["net_energy_mwh"] == pytest.approx(89.5)
    assert fact["capacity_factor_pct"] == pytest.approx(75.0)
    assert fact["load_run_id"] == "run-001"


@pytest.mark.unit
def test_build_dimensional_tables_handles_empty_records(
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    now = datetime(2026, 1, 5, 8, 0, tzinfo=UTC)
    tables = build_dimensional_tables(
        valid_records=[],
        asset_catalog=asset_catalog_map,
        load_run_id="run-empty",
        loaded_at_utc=now,
    )
    assert len(tables.dim_asset) == len(asset_catalog_map)
    assert tables.dim_time.empty
    assert tables.fact_energy_telemetry.empty
