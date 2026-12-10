"""Reproducible synthetic energy telemetry generator with controlled anomaly injection."""

from __future__ import annotations

import csv
import json
import math
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Literal

from energy_telemetry.domain.models import AssetMetadata, AssetType, SensorStatus
from energy_telemetry.ingestion.assets import DEFAULT_ASSET_CATALOG

TELEMETRY_COLUMNS: tuple[str, ...] = (
    "asset_id",
    "recorded_at_utc",
    "generation_mwh",
    "consumption_mwh",
    "grid_frequency_hz",
    "ambient_temp_c",
    "wind_speed_ms",
    "sensor_status",
    "is_curtailed",
)


@dataclass(frozen=True)
class GenerationConfig:
    """Parameters controlling deterministic synthetic telemetry generation."""

    days: int = 7
    seed: int = 42
    start_date_utc: datetime = datetime(2026, 1, 1, 0, 0, tzinfo=UTC)
    anomaly_rate: float = 0.05
    duplicate_rate: float = 0.02
    file_format: Literal["csv", "jsonl"] = "csv"


def _simulate_valid_reading(
    asset: AssetMetadata,
    timestamp: datetime,
    rng: random.Random,
) -> dict[str, Any]:
    """Generate a physically plausible hourly SCADA reading for an asset."""
    hour = timestamp.hour
    day_angle = 2.0 * math.pi * (hour / 24.0)

    # North Sea / Western Norway coastal ambient temperature profile
    ambient_temp_c = round(6.5 + 3.5 * math.sin(day_angle - 2.1) + rng.gauss(0.0, 1.2), 2)
    wind_speed_ms: float | None = round(
        max(0.5, 9.5 + 3.0 * math.cos(day_angle) + rng.gauss(0, 2.5)),
        2,
    )
    grid_frequency_hz = round(50.0 + rng.gauss(0.0, 0.045), 3)

    generation_mwh = 0.0
    consumption_mwh = 0.0
    is_curtailed = False

    if asset.asset_type == AssetType.OFFSHORE_WIND:
        assert wind_speed_ms is not None
        # Cubic-like wind turbine power curve capped at rated capacity
        if wind_speed_ms < 3.0 or wind_speed_ms > 25.0:
            cf = 0.0
            is_curtailed = wind_speed_ms > 25.0
        else:
            cf = min(1.0, ((wind_speed_ms - 3.0) / 11.0) ** 2.2)
            if cf > 0.92 and rng.random() < 0.15:
                cf *= 0.8
                is_curtailed = True
        generation_mwh = round(asset.rated_capacity_mw * cf, 4)
        consumption_mwh = round(rng.uniform(0.1, 0.6), 4)  # auxiliary station load

    elif asset.asset_type == AssetType.HYDRO:
        # Dispatchable hydro ramps up during daytime peaks
        peak_factor = 0.72 if 7 <= hour <= 21 else 0.38
        cf = max(0.15, min(0.95, peak_factor + rng.gauss(0.0, 0.08)))
        generation_mwh = round(asset.rated_capacity_mw * cf, 4)
        consumption_mwh = round(rng.uniform(0.2, 1.2), 4)

    elif asset.asset_type == AssetType.SOLAR:
        # Daylight bell curve peaking at 12:00 UTC
        solar_elevation = (
            max(0.0, math.sin(math.pi * (hour - 6) / 12.0)) if 6 <= hour <= 18 else 0.0
        )
        cloud_factor = rng.uniform(0.55, 1.0)
        cf = min(0.92, solar_elevation * cloud_factor)
        generation_mwh = round(asset.rated_capacity_mw * cf, 4)
        consumption_mwh = round(rng.uniform(0.02, 0.15), 4)
        wind_speed_ms = None  # solar station does not report anemometer wind speed

    elif asset.asset_type == AssetType.INDUSTRIAL_LOAD:
        # Continuous smelter load with slight weekday/shift variance
        base_load = 0.78 if timestamp.weekday() < 5 else 0.68
        load_factor = max(0.45, min(0.98, base_load + rng.gauss(0.0, 0.05)))
        generation_mwh = 0.0
        consumption_mwh = round(asset.rated_capacity_mw * load_factor, 4)
        wind_speed_ms = None

    elif asset.asset_type == AssetType.BATTERY_STORAGE:
        # Arbitrage behavior: charge overnight off-peak, discharge during morning/evening peaks
        if hour in (1, 2, 3, 4, 5):
            generation_mwh = 0.0
            consumption_mwh = round(asset.rated_capacity_mw * rng.uniform(0.35, 0.75), 4)
        elif hour in (8, 9, 17, 18, 19, 20):
            generation_mwh = round(asset.rated_capacity_mw * rng.uniform(0.40, 0.85), 4)
            consumption_mwh = round(rng.uniform(0.05, 0.25), 4)
        else:
            generation_mwh = round(rng.uniform(0.0, 2.5), 4)
            consumption_mwh = round(rng.uniform(0.2, 2.0), 4)
        wind_speed_ms = None

    sensor_status = (
        SensorStatus.ONLINE.value
        if rng.random() > 0.06
        else rng.choice([SensorStatus.DEGRADED.value, SensorStatus.MAINTENANCE.value])
    )

    return {
        "asset_id": asset.asset_id,
        "recorded_at_utc": timestamp.isoformat(),
        "generation_mwh": generation_mwh,
        "consumption_mwh": consumption_mwh,
        "grid_frequency_hz": grid_frequency_hz,
        "ambient_temp_c": ambient_temp_c,
        "wind_speed_ms": "" if wind_speed_ms is None else wind_speed_ms,
        "sensor_status": sensor_status,
        "is_curtailed": str(is_curtailed).lower(),
    }


def _inject_anomaly(
    row: dict[str, Any],
    asset: AssetMetadata,
    rng: random.Random,
) -> dict[str, Any]:
    """Mutate a copy of a valid reading with a realistic SCADA / telemetry fault."""
    corrupted = dict(row)
    fault_type = rng.choice(
        [
            "negative_generation",
            "capacity_overdrive",
            "grid_freq_excursion",
            "ambient_temp_spike",
            "unknown_asset",
            "invalid_sensor_status",
            "malformed_timestamp",
        ]
    )

    if fault_type == "negative_generation":
        corrupted["generation_mwh"] = round(-rng.uniform(1.5, 25.0), 4)
    elif fault_type == "capacity_overdrive":
        corrupted["generation_mwh"] = round(asset.rated_capacity_mw * rng.uniform(1.25, 1.8), 4)
    elif fault_type == "grid_freq_excursion":
        corrupted["grid_frequency_hz"] = round(rng.choice([47.4, 52.8, 0.0]), 3)
    elif fault_type == "ambient_temp_spike":
        corrupted["ambient_temp_c"] = round(rng.choice([-88.5, 115.2]), 2)
    elif fault_type == "unknown_asset":
        corrupted["asset_id"] = "NO-UNKNOWN-99"
    elif fault_type == "invalid_sensor_status":
        corrupted["sensor_status"] = "FAULT_CODE_999"
    elif fault_type == "malformed_timestamp":
        corrupted["recorded_at_utc"] = "not-a-valid-timestamp"

    return corrupted


def generate_synthetic_telemetry(
    output_path: Path,
    config: GenerationConfig | None = None,
    assets: tuple[AssetMetadata, ...] = DEFAULT_ASSET_CATALOG,
) -> int:
    """Generate a reproducible synthetic telemetry dataset and write it to CSV or JSONL.

    Returns the total number of rows written (including injected anomalies and duplicates).
    """
    cfg = config or GenerationConfig()
    if cfg.days <= 0:
        raise ValueError("days must be a positive integer.")
    if not (0.0 <= cfg.anomaly_rate <= 1.0):
        raise ValueError("anomaly_rate must be between 0.0 and 1.0.")
    if not (0.0 <= cfg.duplicate_rate <= 1.0):
        raise ValueError("duplicate_rate must be between 0.0 and 1.0.")

    rng = random.Random(cfg.seed)
    rows: list[dict[str, Any]] = []
    total_hours = cfg.days * 24

    for hour_offset in range(total_hours):
        ts = cfg.start_date_utc + timedelta(hours=hour_offset)
        for asset in assets:
            row = _simulate_valid_reading(asset=asset, timestamp=ts, rng=rng)
            is_anomalous = rng.random() < cfg.anomaly_rate
            if is_anomalous:
                rows.append(_inject_anomaly(row=row, asset=asset, rng=rng))
            else:
                rows.append(row)
                # Inject occasional duplicate SCADA packets (same natural key)
                if rng.random() < cfg.duplicate_rate:
                    duplicate_row = dict(row)
                    rows.append(duplicate_row)

    output_path.parent.mkdir(parents=True, exist_ok=True)

    if cfg.file_format == "csv":
        with output_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=TELEMETRY_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
    elif cfg.file_format == "jsonl":
        with output_path.open("w", encoding="utf-8") as fh:
            for item in rows:
                json_item = dict(item)
                if json_item["wind_speed_ms"] == "":
                    json_item["wind_speed_ms"] = None
                json_item["is_curtailed"] = json_item["is_curtailed"] == "true"
                fh.write(json.dumps(json_item) + "\n")
    else:
        raise ValueError(f"Unsupported file_format: {cfg.file_format}")

    return len(rows)
