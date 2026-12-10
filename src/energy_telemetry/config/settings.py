"""Typed runtime configuration loaded from environment variables and `.env`."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class DataQualityConfig(BaseModel):
    """Thresholds governing the Data Quality rules engine."""

    max_quarantine_ratio: float = Field(default=0.25, ge=0.0, le=1.0)
    min_grid_frequency_hz: float = Field(default=49.0, gt=0.0)
    max_grid_frequency_hz: float = Field(default=51.0, gt=0.0)
    min_ambient_temp_c: float = Field(default=-45.0)
    max_ambient_temp_c: float = Field(default=60.0)
    max_wind_speed_ms: float = Field(default=55.0, gt=0.0)
    max_capacity_overdrive_ratio: float = Field(default=1.05, ge=1.0, le=2.0)

    @model_validator(mode="after")
    def validate_bounds(self) -> DataQualityConfig:
        if self.min_grid_frequency_hz >= self.max_grid_frequency_hz:
            raise ValueError(
                "min_grid_frequency_hz must be strictly less than max_grid_frequency_hz"
            )
        if self.min_ambient_temp_c >= self.max_ambient_temp_c:
            raise ValueError("min_ambient_temp_c must be strictly less than max_ambient_temp_c")
        return self


class Settings(BaseSettings):
    """Top-level pipeline configuration sourced from `ETL_*` environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="ETL_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    database_url: str = Field(
        default="sqlite:///./data/energy_telemetry.db",
        description="SQLAlchemy 2.0 database URL (PostgreSQL or SQLite).",
    )
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = Field(default="INFO")
    log_format: Literal["console", "json"] = Field(default="console")

    # Data quality settings (flat env vars mapped into DataQualityConfig)
    max_quarantine_ratio: float = Field(default=0.25, ge=0.0, le=1.0)
    min_grid_frequency_hz: float = Field(default=49.0, gt=0.0)
    max_grid_frequency_hz: float = Field(default=51.0, gt=0.0)
    min_ambient_temp_c: float = Field(default=-45.0)
    max_ambient_temp_c: float = Field(default=60.0)
    max_wind_speed_ms: float = Field(default=55.0, gt=0.0)
    max_capacity_overdrive_ratio: float = Field(default=1.05, ge=1.0, le=2.0)

    data_dir: Path = Field(default=Path("data"))
    default_seed: int = Field(default=42)

    @property
    def dq(self) -> DataQualityConfig:
        """Return a validated DataQualityConfig view of the settings."""
        return DataQualityConfig(
            max_quarantine_ratio=self.max_quarantine_ratio,
            min_grid_frequency_hz=self.min_grid_frequency_hz,
            max_grid_frequency_hz=self.max_grid_frequency_hz,
            min_ambient_temp_c=self.min_ambient_temp_c,
            max_ambient_temp_c=self.max_ambient_temp_c,
            max_wind_speed_ms=self.max_wind_speed_ms,
            max_capacity_overdrive_ratio=self.max_capacity_overdrive_ratio,
        )
