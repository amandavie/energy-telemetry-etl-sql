"""Unit tests for the reproducible synthetic telemetry generator."""

from __future__ import annotations

from pathlib import Path

import pytest

from energy_telemetry.ingestion.assets import DEFAULT_ASSET_CATALOG
from energy_telemetry.ingestion.generator import GenerationConfig, generate_synthetic_telemetry


@pytest.mark.unit
def test_generator_is_byte_reproducible_with_same_seed(tmp_path: Path) -> None:
    out_a = tmp_path / "run_a.csv"
    out_b = tmp_path / "run_b.csv"
    cfg = GenerationConfig(days=2, seed=1234, anomaly_rate=0.08, duplicate_rate=0.04)

    count_a = generate_synthetic_telemetry(out_a, config=cfg)
    count_b = generate_synthetic_telemetry(out_b, config=cfg)

    assert count_a == count_b
    assert out_a.read_bytes() == out_b.read_bytes()


@pytest.mark.unit
def test_generator_zero_anomalies_and_duplicates_exact_row_count(tmp_path: Path) -> None:
    out = tmp_path / "clean.jsonl"
    cfg = GenerationConfig(
        days=3,
        seed=42,
        anomaly_rate=0.0,
        duplicate_rate=0.0,
        file_format="jsonl",
    )
    count = generate_synthetic_telemetry(out, config=cfg)
    expected_rows = 3 * 24 * len(DEFAULT_ASSET_CATALOG)

    assert count == expected_rows
    assert len(out.read_text(encoding="utf-8").strip().splitlines()) == expected_rows


@pytest.mark.unit
@pytest.mark.parametrize(
    ("kwargs", "expected_msg"),
    [
        ({"days": 0}, "days must be a positive integer"),
        ({"anomaly_rate": -0.1}, "anomaly_rate must be between 0.0 and 1.0"),
        ({"duplicate_rate": 1.2}, "duplicate_rate must be between 0.0 and 1.0"),
    ],
)
def test_generator_rejects_invalid_config(
    tmp_path: Path,
    kwargs: dict[str, object],
    expected_msg: str,
) -> None:
    cfg = GenerationConfig(**kwargs)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match=expected_msg):
        generate_synthetic_telemetry(tmp_path / "bad.csv", config=cfg)
