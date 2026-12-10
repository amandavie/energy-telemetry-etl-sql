"""End-to-end integration tests: Star Schema load, idempotency, DQ gate, and CLI."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from energy_telemetry.cli.main import main as cli_main
from energy_telemetry.config.settings import DataQualityConfig
from energy_telemetry.domain.exceptions import DataQualityThresholdError, ExtractionError
from energy_telemetry.domain.models import RunStatus
from energy_telemetry.ingestion.generator import GenerationConfig, generate_synthetic_telemetry
from energy_telemetry.pipeline.orchestrator import TelemetryETLPipeline
from energy_telemetry.storage.database import create_db_engine
from energy_telemetry.storage.repository import TelemetryRepository


@pytest.mark.integration
def test_e2e_csv_pipeline_and_idempotent_rerun(
    sqlite_engine: Engine,
    dq_config: DataQualityConfig,
    tmp_path: Path,
) -> None:
    csv_path = tmp_path / "telemetry.csv"
    generate_synthetic_telemetry(
        csv_path,
        config=GenerationConfig(days=2, seed=42, anomaly_rate=0.06, duplicate_rate=0.03),
    )

    pipeline = TelemetryETLPipeline(engine=sqlite_engine, dq_config=dq_config)

    # First run
    first_summary = pipeline.run(csv_path)
    assert first_summary.status == RunStatus.SUCCEEDED
    assert first_summary.rows_extracted > 0
    assert first_summary.rows_valid == first_summary.rows_loaded
    assert first_summary.rows_quarantined > 0

    with sqlite_engine.connect() as conn:
        fact_count_after_first = conn.execute(
            text("SELECT COUNT(*) FROM fact_energy_telemetry")
        ).scalar_one()
        quarantine_count_after_first = conn.execute(
            text("SELECT COUNT(*) FROM dq_quarantine_telemetry")
        ).scalar_one()

    assert fact_count_after_first == first_summary.rows_loaded
    assert quarantine_count_after_first == first_summary.rows_quarantined

    # Second run of identical file must be completely idempotent (no duplicate facts/quarantine)
    second_summary = pipeline.run(csv_path)
    assert second_summary.status == RunStatus.SUCCEEDED

    with sqlite_engine.connect() as conn:
        fact_count_after_second = conn.execute(
            text("SELECT COUNT(*) FROM fact_energy_telemetry")
        ).scalar_one()
        quarantine_count_after_second = conn.execute(
            text("SELECT COUNT(*) FROM dq_quarantine_telemetry")
        ).scalar_one()
        audit_runs_count = conn.execute(
            text("SELECT COUNT(*) FROM etl_pipeline_runs WHERE status = 'SUCCEEDED'")
        ).scalar_one()
        view_rows = conn.execute(
            text("SELECT COUNT(*) FROM vw_daily_asset_performance")
        ).scalar_one()

    assert fact_count_after_second == fact_count_after_first
    assert quarantine_count_after_second == quarantine_count_after_first
    assert audit_runs_count == 2
    assert view_rows > 0


@pytest.mark.integration
def test_e2e_jsonl_pipeline_and_late_correction_upsert(
    sqlite_engine: Engine,
    dq_config: DataQualityConfig,
    tmp_path: Path,
) -> None:
    jsonl_v1 = tmp_path / "batch_v1.jsonl"
    jsonl_v2 = tmp_path / "batch_v2.jsonl"

    record_v1 = {
        "asset_id": "NO-ROG-HYDRO-01",
        "recorded_at_utc": "2026-02-01T10:00:00+00:00",
        "generation_mwh": 120.0,
        "consumption_mwh": 0.4,
        "grid_frequency_hz": 50.0,
        "ambient_temp_c": 3.2,
        "wind_speed_ms": None,
        "sensor_status": "ONLINE",
        "is_curtailed": False,
    }
    record_v2 = {**record_v1, "generation_mwh": 135.5}

    jsonl_v1.write_text(json.dumps(record_v1) + "\n", encoding="utf-8")
    jsonl_v2.write_text(json.dumps(record_v2) + "\n", encoding="utf-8")

    pipeline = TelemetryETLPipeline(engine=sqlite_engine, dq_config=dq_config)
    pipeline.run(jsonl_v1)
    pipeline.run(jsonl_v2)

    with sqlite_engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT generation_mwh, net_energy_mwh FROM fact_energy_telemetry "
                "WHERE asset_id = 'NO-ROG-HYDRO-01' AND time_key = 2026020110"
            )
        ).fetchall()

    assert len(rows) == 1
    assert rows[0][0] == pytest.approx(135.5)
    assert rows[0][1] == pytest.approx(135.1)


@pytest.mark.integration
def test_quality_gate_fails_batch_but_persists_quarantine_forensics(
    sqlite_engine: Engine,
    tmp_path: Path,
) -> None:
    corrupt_csv = tmp_path / "high_fault_rate.csv"
    generate_synthetic_telemetry(
        corrupt_csv,
        config=GenerationConfig(days=1, seed=7, anomaly_rate=0.50, duplicate_rate=0.0),
    )

    strict_dq = DataQualityConfig(max_quarantine_ratio=0.10)
    pipeline = TelemetryETLPipeline(engine=sqlite_engine, dq_config=strict_dq)

    with pytest.raises(DataQualityThresholdError):
        pipeline.run(corrupt_csv)

    with sqlite_engine.connect() as conn:
        fact_count = conn.execute(text("SELECT COUNT(*) FROM fact_energy_telemetry")).scalar_one()
        quarantine_count = conn.execute(
            text("SELECT COUNT(*) FROM dq_quarantine_telemetry")
        ).scalar_one()
        run_status, err_msg = conn.execute(
            text(
                "SELECT status, error_message FROM etl_pipeline_runs "
                "ORDER BY started_at_utc DESC LIMIT 1"
            )
        ).one()

    assert fact_count == 0
    assert quarantine_count > 0
    assert run_status == RunStatus.FAILED.value
    assert "Data quality gate failed" in err_msg


@pytest.mark.integration
def test_missing_file_raises_extraction_error(
    sqlite_engine: Engine,
    dq_config: DataQualityConfig,
    tmp_path: Path,
) -> None:
    pipeline = TelemetryETLPipeline(engine=sqlite_engine, dq_config=dq_config)
    with pytest.raises(ExtractionError, match="not found"):
        pipeline.run(tmp_path / "does_not_exist.csv")


@pytest.mark.integration
def test_cli_full_workflow_and_error_exit_code(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    db_url = f"sqlite:///{(tmp_path / 'cli.db').as_posix()}"
    csv_file = tmp_path / "cli_sample.csv"

    assert cli_main(["generate", "--days", "1", "--seed", "42", "--output", str(csv_file)]) == 0
    assert cli_main(["init-db", "--database-url", db_url]) == 0
    assert cli_main(["run", "--input", str(csv_file), "--database-url", db_url]) == 0

    capsys.readouterr()  # flush prior stdout before checking JSON report
    assert cli_main(["report", "--database-url", db_url, "--json"]) == 0
    report_payload = json.loads(capsys.readouterr().out)
    assert len(report_payload["recent_runs"]) == 1
    assert len(report_payload["asset_summary"]) > 0

    # Verify non-zero exit code on missing file
    assert (
        cli_main(["run", "--input", str(tmp_path / "missing.csv"), "--database-url", db_url]) == 1
    )

    # Verify repository report helper directly as well
    engine = create_db_engine(db_url)
    try:
        repo = TelemetryRepository(engine=engine)
        assert len(repo.fetch_operational_report()["recent_runs"]) == 1
    finally:
        engine.dispose()
