"""End-to-end orchestrator coordinating Extract -> DQ -> Transform -> Load -> Audit."""

from __future__ import annotations

import uuid
from datetime import UTC, datetime
from pathlib import Path

import structlog
from sqlalchemy.engine import Engine

from energy_telemetry.config.logging import get_logger
from energy_telemetry.config.settings import DataQualityConfig
from energy_telemetry.domain.exceptions import (
    DataQualityThresholdError,
    TelemetryETLError,
)
from energy_telemetry.domain.models import AssetMetadata, PipelineRunSummary, RunStatus
from energy_telemetry.ingestion.assets import DEFAULT_ASSET_CATALOG, get_asset_catalog_map
from energy_telemetry.ingestion.extractor import extract_telemetry_file
from energy_telemetry.quality.rules import DataQualityEngine
from energy_telemetry.storage.repository import TelemetryRepository
from energy_telemetry.transform.dimensional import build_dimensional_tables

logger = get_logger(__name__)


class TelemetryETLPipeline:
    """Transactional, observable ETL pipeline for hourly energy telemetry."""

    def __init__(
        self,
        engine: Engine,
        dq_config: DataQualityConfig,
        asset_catalog: tuple[AssetMetadata, ...] = DEFAULT_ASSET_CATALOG,
    ) -> None:
        self._engine = engine
        self._dq_config = dq_config
        self._asset_map = get_asset_catalog_map(asset_catalog)
        self._dq_engine = DataQualityEngine(config=dq_config, asset_catalog=self._asset_map)
        self._repository = TelemetryRepository(engine=engine)

    def run(self, input_path: Path) -> PipelineRunSummary:
        """Execute a full ETL batch with explicit audit tracking and DQ threshold gating."""
        run_id = str(uuid.uuid4())
        started_at = datetime.now(UTC)

        structlog.contextvars.bind_contextvars(run_id=run_id, source_file=str(input_path))
        run_registered = False
        source_checksum = "UNCOMPUTED"
        rows_extracted = 0
        rows_valid = 0
        rows_quarantined = 0
        rows_deduplicated = 0
        dq_pass_rate_pct = 0.0
        rule_violations: dict[str, int] = {}

        try:
            logger.info("etl_run_started")

            # 1. Extract & fingerprint raw batch
            batch = extract_telemetry_file(input_path)
            source_checksum = batch.source_checksum
            rows_extracted = len(batch.records)

            self._repository.start_run(
                run_id=run_id,
                source_file=batch.source_file,
                source_checksum=source_checksum,
                started_at_utc=started_at,
            )
            run_registered = True
            logger.info(
                "extract_completed",
                rows_extracted=rows_extracted,
                source_checksum=source_checksum[:12],
            )

            # 2. Data Quality validation & deduplication
            dq_result = self._dq_engine.evaluate_batch(
                raw_records=batch.records,
                source_checksum=source_checksum,
            )
            rows_valid = dq_result.rows_valid
            rows_quarantined = dq_result.rows_quarantined
            rows_deduplicated = dq_result.rows_deduplicated
            dq_pass_rate_pct = dq_result.dq_pass_rate_pct
            rule_violations = dq_result.rule_violation_counts

            logger.info(
                "quality_evaluation_completed",
                rows_valid=rows_valid,
                rows_quarantined=rows_quarantined,
                rows_deduplicated=rows_deduplicated,
                dq_pass_rate_pct=dq_pass_rate_pct,
                quarantine_ratio=round(dq_result.quarantine_ratio, 4),
                rule_violations=rule_violations,
            )

            # 3. Quality Gate enforcement (persist quarantine forensics before failing)
            if dq_result.quarantine_ratio > self._dq_config.max_quarantine_ratio:
                self._repository.save_quarantined_records(
                    quarantined_records=dq_result.quarantined_records,
                    run_id=run_id,
                    source_file=batch.source_file,
                    quarantined_at_utc=datetime.now(UTC),
                )
                raise DataQualityThresholdError(
                    quarantine_ratio=dq_result.quarantine_ratio,
                    max_allowed_ratio=self._dq_config.max_quarantine_ratio,
                )

            # 4. Dimensional Star Schema Transformation
            load_ts = datetime.now(UTC)
            dimensional_tables = build_dimensional_tables(
                valid_records=dq_result.valid_records,
                asset_catalog=self._asset_map,
                load_run_id=run_id,
                loaded_at_utc=load_ts,
            )

            # 5. Atomic Idempotent Load (Dimensions + Facts + Quarantine)
            rows_loaded = self._repository.load_star_schema_and_quarantine(
                tables=dimensional_tables,
                quarantined_records=dq_result.quarantined_records,
                run_id=run_id,
                source_file=batch.source_file,
                loaded_at_utc=load_ts,
            )

            finished_at = datetime.now(UTC)
            summary = PipelineRunSummary(
                run_id=run_id,
                source_file=batch.source_file,
                source_checksum=source_checksum,
                status=RunStatus.SUCCEEDED,
                started_at_utc=started_at,
                finished_at_utc=finished_at,
                rows_extracted=rows_extracted,
                rows_valid=rows_valid,
                rows_quarantined=rows_quarantined,
                rows_deduplicated=rows_deduplicated,
                rows_loaded=rows_loaded,
                dq_pass_rate_pct=dq_pass_rate_pct,
                rule_violation_counts=rule_violations,
            )
            self._repository.finish_run(summary)

            logger.info(
                "etl_run_succeeded",
                rows_loaded=rows_loaded,
                duration_seconds=round((finished_at - started_at).total_seconds(), 3),
            )
            return summary

        except TelemetryETLError as exc:
            finished_at = datetime.now(UTC)
            logger.error("etl_run_failed", error_type=type(exc).__name__, error=str(exc))
            if run_registered:
                failed_summary = PipelineRunSummary(
                    run_id=run_id,
                    source_file=str(input_path),
                    source_checksum=source_checksum,
                    status=RunStatus.FAILED,
                    started_at_utc=started_at,
                    finished_at_utc=finished_at,
                    rows_extracted=rows_extracted,
                    rows_valid=rows_valid,
                    rows_quarantined=rows_quarantined,
                    rows_deduplicated=rows_deduplicated,
                    rows_loaded=0,
                    dq_pass_rate_pct=dq_pass_rate_pct,
                    rule_violation_counts=rule_violations,
                    error_message=str(exc),
                )
                self._repository.finish_run(failed_summary)
            raise
        finally:
            structlog.contextvars.clear_contextvars()
