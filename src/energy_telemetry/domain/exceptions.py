"""Explicit domain exception hierarchy for reliable ETL error handling."""

from __future__ import annotations


class TelemetryETLError(Exception):
    """Base exception for all Energy Telemetry ETL pipeline failures."""


class ConfigurationError(TelemetryETLError):
    """Raised when runtime configuration or SQL schema paths are invalid."""


class ExtractionError(TelemetryETLError):
    """Raised when reading or parsing a raw telemetry input file fails."""


class DataQualityThresholdError(TelemetryETLError):
    """Raised when quarantined rows exceed the configured failure ratio threshold."""

    def __init__(self, quarantine_ratio: float, max_allowed_ratio: float) -> None:
        self.quarantine_ratio = quarantine_ratio
        self.max_allowed_ratio = max_allowed_ratio
        super().__init__(
            f"Data quality gate failed: quarantine ratio {quarantine_ratio:.2%} "
            f"exceeds maximum allowed threshold {max_allowed_ratio:.2%}."
        )


class DatabaseLoadError(TelemetryETLError):
    """Raised when schema initialization or database persistence fails."""
