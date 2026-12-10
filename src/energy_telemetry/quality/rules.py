"""Modular Data Quality rules engine for industrial energy telemetry."""

from __future__ import annotations

import hashlib
import json
from collections import Counter
from datetime import datetime
from enum import StrEnum
from typing import Any

from pydantic import ValidationError

from energy_telemetry.config.settings import DataQualityConfig
from energy_telemetry.domain.models import (
    AssetMetadata,
    AssetType,
    QualityEvaluationResult,
    QuarantinedRecord,
    TelemetryRecord,
)


class RuleCode(StrEnum):
    """Standardized DQ rule identifiers stored in `dq_quarantine_telemetry`."""

    SCHEMA_INVALID = "DQ_SCHEMA_INVALID"
    UNKNOWN_ASSET = "DQ_UNKNOWN_ASSET"
    TIMESTAMP_NOT_HOURLY = "DQ_TIMESTAMP_NOT_HOURLY"
    NEGATIVE_GENERATION = "DQ_NEGATIVE_GENERATION"
    NEGATIVE_CONSUMPTION = "DQ_NEGATIVE_CONSUMPTION"
    CAPACITY_OVERDRIVE = "DQ_CAPACITY_OVERDRIVE"
    GRID_FREQ_OUT_OF_RANGE = "DQ_GRID_FREQ_OUT_OF_RANGE"
    AMBIENT_TEMP_OUT_OF_RANGE = "DQ_AMBIENT_TEMP_OUT_OF_RANGE"
    WIND_SPEED_INVALID = "DQ_WIND_SPEED_INVALID"


def _build_quarantine_id(source_checksum: str, row_number: int, rule_codes: list[str]) -> str:
    """Create a deterministic quarantine primary key for idempotent batch replays."""
    fingerprint = f"{source_checksum}:{row_number}:{','.join(sorted(rule_codes))}"
    return hashlib.sha256(fingerprint.encode("utf-8")).hexdigest()[:32]


class DataQualityEngine:
    """Evaluates schema, referential, physical, and deduplication rules on raw telemetry."""

    def __init__(
        self,
        config: DataQualityConfig,
        asset_catalog: dict[str, AssetMetadata],
    ) -> None:
        self._config = config
        self._asset_catalog = asset_catalog

    def evaluate_batch(
        self,
        raw_records: list[tuple[int, dict[str, Any]]],
        source_checksum: str,
    ) -> QualityEvaluationResult:
        """Validate every raw record, route failures to quarantine, and deduplicate valid rows."""
        schema_and_rule_valid: list[TelemetryRecord] = []
        quarantined: list[QuarantinedRecord] = []
        violation_counter: Counter[str] = Counter()

        for row_number, payload in raw_records:
            record, violations = self._evaluate_single_row(row_number=row_number, payload=payload)
            if violations or record is None:
                rule_codes = [code for code, _ in violations]
                reasons = [reason for _, reason in violations]
                for code in rule_codes:
                    violation_counter[code] += 1

                quarantined.append(
                    QuarantinedRecord(
                        quarantine_id=_build_quarantine_id(
                            source_checksum=source_checksum,
                            row_number=row_number,
                            rule_codes=rule_codes,
                        ),
                        source_row_number=row_number,
                        asset_id=str(payload["asset_id"]) if payload.get("asset_id") else None,
                        recorded_at_raw=(
                            str(payload["recorded_at_utc"])
                            if payload.get("recorded_at_utc") is not None
                            else None
                        ),
                        rule_codes=rule_codes,
                        failure_reasons=reasons,
                        raw_payload_json=json.dumps(payload, sort_keys=True, default=str),
                    )
                )
            else:
                schema_and_rule_valid.append(record)

        deduped_records, deduplicated_count = self._deduplicate(schema_and_rule_valid)

        return QualityEvaluationResult(
            valid_records=deduped_records,
            quarantined_records=quarantined,
            rows_extracted=len(raw_records),
            rows_deduplicated=deduplicated_count,
            rule_violation_counts=dict(violation_counter),
        )

    def _evaluate_single_row(
        self,
        row_number: int,
        payload: dict[str, Any],
    ) -> tuple[TelemetryRecord | None, list[tuple[str, str]]]:
        """Run Pydantic schema validation followed by physical/business domain checks."""
        try:
            record = TelemetryRecord.model_validate({"source_row_number": row_number, **payload})
        except ValidationError as exc:
            formatted_errors = "; ".join(
                f"{'.'.join(str(loc) for loc in err['loc'])}: {err['msg']}" for err in exc.errors()
            )
            return None, [(RuleCode.SCHEMA_INVALID.value, formatted_errors)]

        violations: list[tuple[str, str]] = []

        # 1. Referential integrity against dim_asset catalog
        asset = self._asset_catalog.get(record.asset_id)
        if asset is None:
            violations.append(
                (
                    RuleCode.UNKNOWN_ASSET.value,
                    f"Asset '{record.asset_id}' is not registered in the asset catalog.",
                )
            )

        # 2. Hourly grain alignment check (HH:00:00 UTC)
        if (
            record.recorded_at_utc.minute != 0
            or record.recorded_at_utc.second != 0
            or record.recorded_at_utc.microsecond != 0
        ):
            violations.append(
                (
                    RuleCode.TIMESTAMP_NOT_HOURLY.value,
                    (
                        f"Timestamp '{record.recorded_at_utc.isoformat()}' "
                        "is not aligned to top-of-hour."
                    ),
                )
            )

        # 3. Non-negative energy meter readings
        if record.generation_mwh < 0.0:
            violations.append(
                (
                    RuleCode.NEGATIVE_GENERATION.value,
                    f"generation_mwh={record.generation_mwh} cannot be negative.",
                )
            )

        if record.consumption_mwh < 0.0:
            violations.append(
                (
                    RuleCode.NEGATIVE_CONSUMPTION.value,
                    f"consumption_mwh={record.consumption_mwh} cannot be negative.",
                )
            )

        # 4. Physical capacity overdrive check (1h MWh cannot exceed rated MW * tolerance)
        if asset is not None:
            max_plausible_mwh = asset.rated_capacity_mw * self._config.max_capacity_overdrive_ratio
            if record.generation_mwh > max_plausible_mwh:
                violations.append(
                    (
                        RuleCode.CAPACITY_OVERDRIVE.value,
                        (
                            f"generation_mwh={record.generation_mwh} exceeds rated limit "
                            f"{max_plausible_mwh:.2f} MWh for asset '{asset.asset_id}'."
                        ),
                    )
                )

        # 5. Synchronous grid frequency tolerance (European/Nordic 50 Hz grid)
        if not (
            self._config.min_grid_frequency_hz
            <= record.grid_frequency_hz
            <= self._config.max_grid_frequency_hz
        ):
            violations.append(
                (
                    RuleCode.GRID_FREQ_OUT_OF_RANGE.value,
                    (
                        f"grid_frequency_hz={record.grid_frequency_hz} outside "
                        f"[{self._config.min_grid_frequency_hz}, "
                        f"{self._config.max_grid_frequency_hz}] Hz."
                    ),
                )
            )

        # 6. Ambient temperature sensor bounds
        if not (
            self._config.min_ambient_temp_c
            <= record.ambient_temp_c
            <= self._config.max_ambient_temp_c
        ):
            violations.append(
                (
                    RuleCode.AMBIENT_TEMP_OUT_OF_RANGE.value,
                    (
                        f"ambient_temp_c={record.ambient_temp_c} outside "
                        f"[{self._config.min_ambient_temp_c}, {self._config.max_ambient_temp_c}] C."
                    ),
                )
            )

        # 7. Wind speed plausibility (required for offshore wind turbines)
        if (
            asset is not None
            and asset.asset_type == AssetType.OFFSHORE_WIND
            and record.wind_speed_ms is None
        ):
            violations.append(
                (
                    RuleCode.WIND_SPEED_INVALID.value,
                    f"wind_speed_ms is required for OFFSHORE_WIND asset '{asset.asset_id}'.",
                )
            )
        elif record.wind_speed_ms is not None and not (
            0.0 <= record.wind_speed_ms <= self._config.max_wind_speed_ms
        ):
            violations.append(
                (
                    RuleCode.WIND_SPEED_INVALID.value,
                    (
                        f"wind_speed_ms={record.wind_speed_ms} outside "
                        f"[0.0, {self._config.max_wind_speed_ms}] m/s."
                    ),
                )
            )

        if violations:
            return None, violations
        return record, []

    @staticmethod
    def _deduplicate(records: list[TelemetryRecord]) -> tuple[list[TelemetryRecord], int]:
        """Deduplicate valid rows by natural key `(asset_id, recorded_at_utc)`.

        Uses deterministic last-write-wins by `source_row_number` so late-arriving
        corrections within the same batch supersede earlier duplicates.
        """
        by_natural_key: dict[tuple[str, datetime], TelemetryRecord] = {}
        duplicates_removed = 0

        for record in records:
            key = (record.asset_id, record.recorded_at_utc)
            if key in by_natural_key:
                duplicates_removed += 1
            by_natural_key[key] = record

        ordered = sorted(
            by_natural_key.values(),
            key=lambda item: (item.recorded_at_utc, item.asset_id),
        )
        return ordered, duplicates_removed
