"""Unit tests for the Data Quality rules engine, edge cases, and deduplication."""

from __future__ import annotations

from typing import Any

import pytest

from energy_telemetry.config.settings import DataQualityConfig
from energy_telemetry.domain.models import AssetMetadata
from energy_telemetry.quality.rules import DataQualityEngine, RuleCode


def _valid_payload(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "asset_id": "NO-STV-WIND-01",
        "recorded_at_utc": "2026-01-01T12:00:00+00:00",
        "generation_mwh": 85.5,
        "consumption_mwh": 0.3,
        "grid_frequency_hz": 50.01,
        "ambient_temp_c": 7.4,
        "wind_speed_ms": 11.2,
        "sensor_status": "ONLINE",
        "is_curtailed": False,
    }
    base.update(overrides)
    return base


@pytest.mark.unit
def test_valid_record_passes_all_rules(
    dq_config: DataQualityConfig,
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    engine = DataQualityEngine(config=dq_config, asset_catalog=asset_catalog_map)
    result = engine.evaluate_batch([(1, _valid_payload())], source_checksum="abc123")

    assert result.rows_extracted == 1
    assert result.rows_valid == 1
    assert result.rows_quarantined == 0
    assert result.rows_deduplicated == 0
    assert result.dq_pass_rate_pct == 100.0


@pytest.mark.unit
def test_boundary_values_pass_data_quality(
    dq_config: DataQualityConfig,
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    engine = DataQualityEngine(config=dq_config, asset_catalog=asset_catalog_map)
    # NO-STV-SOLAR-01 has rated capacity 35.0 MW; overdrive ratio 1.05 -> 36.75 MWh allowed
    boundary_rows = [
        (
            1,
            _valid_payload(
                asset_id="NO-STV-SOLAR-01",
                generation_mwh=36.75,
                consumption_mwh=0.0,
                grid_frequency_hz=49.0,
                ambient_temp_c=-45.0,
                wind_speed_ms=None,
            ),
        ),
        (
            2,
            _valid_payload(
                asset_id="NO-STV-SOLAR-01",
                recorded_at_utc="2026-01-01T13:00:00+00:00",
                generation_mwh=0.0,
                grid_frequency_hz=51.0,
                ambient_temp_c=60.0,
                wind_speed_ms=None,
            ),
        ),
    ]
    result = engine.evaluate_batch(boundary_rows, source_checksum="boundary-hash")

    assert result.rows_valid == 2
    assert result.rows_quarantined == 0


@pytest.mark.unit
def test_multiple_physical_violations_captured_on_single_row(
    dq_config: DataQualityConfig,
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    engine = DataQualityEngine(config=dq_config, asset_catalog=asset_catalog_map)
    bad_row = _valid_payload(
        recorded_at_utc="2026-01-01T12:15:00+00:00",  # not top-of-hour
        generation_mwh=-5.0,
        consumption_mwh=-1.0,
        grid_frequency_hz=52.5,
        ambient_temp_c=99.0,
        wind_speed_ms=None,  # required for OFFSHORE_WIND
    )
    result = engine.evaluate_batch([(7, bad_row)], source_checksum="multi-err")

    assert result.rows_valid == 0
    assert result.rows_quarantined == 1
    codes = set(result.quarantined_records[0].rule_codes)
    assert codes == {
        RuleCode.TIMESTAMP_NOT_HOURLY.value,
        RuleCode.NEGATIVE_GENERATION.value,
        RuleCode.NEGATIVE_CONSUMPTION.value,
        RuleCode.GRID_FREQ_OUT_OF_RANGE.value,
        RuleCode.AMBIENT_TEMP_OUT_OF_RANGE.value,
        RuleCode.WIND_SPEED_INVALID.value,
    }


@pytest.mark.unit
def test_schema_errors_unknown_asset_and_overdrive_quarantined(
    dq_config: DataQualityConfig,
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    engine = DataQualityEngine(config=dq_config, asset_catalog=asset_catalog_map)
    rows = [
        (1, _valid_payload(recorded_at_utc="invalid-ts")),
        (2, _valid_payload(generation_mwh=float("nan"))),
        (3, _valid_payload(asset_id="NO-UNKNOWN-99")),
        (4, _valid_payload(generation_mwh=200.0)),  # > 120 * 1.05 = 126 MWh
    ]
    result = engine.evaluate_batch(rows, source_checksum="faults-hash")

    assert result.rows_valid == 0
    assert result.rows_quarantined == 4
    assert result.rule_violation_counts[RuleCode.SCHEMA_INVALID.value] == 2
    assert result.rule_violation_counts[RuleCode.UNKNOWN_ASSET.value] == 1
    assert result.rule_violation_counts[RuleCode.CAPACITY_OVERDRIVE.value] == 1


@pytest.mark.unit
def test_deduplication_keeps_latest_record_for_natural_key(
    dq_config: DataQualityConfig,
    asset_catalog_map: dict[str, AssetMetadata],
) -> None:
    engine = DataQualityEngine(config=dq_config, asset_catalog=asset_catalog_map)
    rows = [
        (1, _valid_payload(generation_mwh=40.0)),
        (2, _valid_payload(generation_mwh=42.5)),  # updated reading for same asset+hour
    ]
    result = engine.evaluate_batch(rows, source_checksum="dedup-hash")

    assert result.rows_extracted == 2
    assert result.rows_valid == 1
    assert result.rows_deduplicated == 1
    assert result.valid_records[0].generation_mwh == 42.5
    assert result.valid_records[0].source_row_number == 2
