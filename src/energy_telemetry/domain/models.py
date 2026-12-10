"""Typed Pydantic domain models for energy telemetry ingestion, DQ, and audit."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator


class AssetType(StrEnum):
    """Supported energy generation, storage, and industrial load asset classes."""

    OFFSHORE_WIND = "OFFSHORE_WIND"
    HYDRO = "HYDRO"
    SOLAR = "SOLAR"
    INDUSTRIAL_LOAD = "INDUSTRIAL_LOAD"
    BATTERY_STORAGE = "BATTERY_STORAGE"


class SensorStatus(StrEnum):
    """Operational telemetry status reported by field SCADA / IoT gateways."""

    ONLINE = "ONLINE"
    DEGRADED = "DEGRADED"
    MAINTENANCE = "MAINTENANCE"


class TariffPeriod(StrEnum):
    """Hourly electricity market tariff buckets (UTC)."""

    OFF_PEAK = "OFF_PEAK"
    MID_PEAK = "MID_PEAK"
    PEAK = "PEAK"


class RunStatus(StrEnum):
    """Lifecycle status of an ETL batch execution."""

    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"


class AssetMetadata(BaseModel):
    """Reference master data for an energy asset in `dim_asset`."""

    model_config = ConfigDict(frozen=True)

    asset_id: str = Field(..., min_length=3, max_length=64)
    asset_name: str = Field(..., min_length=2, max_length=120)
    asset_type: AssetType
    region: str = Field(..., min_length=2, max_length=64)
    rated_capacity_mw: float = Field(..., gt=0.0)
    operator_name: str = Field(..., min_length=2, max_length=100)
    commissioning_year: int = Field(..., ge=1950, le=2100)


class TelemetryRecord(BaseModel):
    """Schema-validated hourly telemetry record prior to business/physical DQ rules."""

    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)

    source_row_number: int = Field(..., ge=1)
    asset_id: str = Field(..., min_length=3, max_length=64)
    recorded_at_utc: datetime
    generation_mwh: float
    consumption_mwh: float
    grid_frequency_hz: float
    ambient_temp_c: float
    wind_speed_ms: float | None = None
    sensor_status: SensorStatus
    is_curtailed: bool = False

    @field_validator("recorded_at_utc", mode="after")
    @classmethod
    def ensure_utc_timezone(cls, value: datetime) -> datetime:
        """Normalize timestamps to timezone-aware UTC."""
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @field_validator(
        "generation_mwh",
        "consumption_mwh",
        "grid_frequency_hz",
        "ambient_temp_c",
        "wind_speed_ms",
        mode="after",
    )
    @classmethod
    def reject_non_finite_floats(cls, value: float | None) -> float | None:
        """Reject NaN and Infinity values that would silently corrupt SQL aggregates."""
        if value is not None and not math.isfinite(value):
            raise ValueError("Numeric telemetry fields must be finite (no NaN/Inf).")
        return value


class QuarantinedRecord(BaseModel):
    """Dead-letter representation of a raw record that failed schema or DQ checks."""

    quarantine_id: str = Field(..., min_length=16, max_length=64)
    source_row_number: int = Field(..., ge=1)
    asset_id: str | None = None
    recorded_at_raw: str | None = None
    rule_codes: list[str] = Field(..., min_length=1)
    failure_reasons: list[str] = Field(..., min_length=1)
    raw_payload_json: str


class QualityEvaluationResult(BaseModel):
    """Outcome of running the Data Quality rules engine over an extracted batch."""

    valid_records: list[TelemetryRecord]
    quarantined_records: list[QuarantinedRecord]
    rows_extracted: int = Field(..., ge=0)
    rows_deduplicated: int = Field(..., ge=0)
    rule_violation_counts: dict[str, int] = Field(default_factory=dict)

    @property
    def rows_valid(self) -> int:
        return len(self.valid_records)

    @property
    def rows_quarantined(self) -> int:
        return len(self.quarantined_records)

    @property
    def quarantine_ratio(self) -> float:
        if self.rows_extracted == 0:
            return 0.0
        return self.rows_quarantined / self.rows_extracted

    @property
    def dq_pass_rate_pct(self) -> float:
        if self.rows_extracted == 0:
            return 100.0
        return round((self.rows_valid / self.rows_extracted) * 100.0, 2)


class PipelineRunSummary(BaseModel):
    """Structured audit summary of a completed or failed ETL run."""

    run_id: str
    source_file: str
    source_checksum: str
    status: RunStatus
    started_at_utc: datetime
    finished_at_utc: datetime
    rows_extracted: int = 0
    rows_valid: int = 0
    rows_quarantined: int = 0
    rows_deduplicated: int = 0
    rows_loaded: int = 0
    dq_pass_rate_pct: float = 0.0
    rule_violation_counts: dict[str, int] = Field(default_factory=dict)
    error_message: str | None = None
