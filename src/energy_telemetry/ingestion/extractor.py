"""Raw telemetry file extractor (CSV and JSONL) with SHA-256 lineage checksums."""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from energy_telemetry.domain.exceptions import ExtractionError

REQUIRED_FIELDS: frozenset[str] = frozenset(
    {
        "asset_id",
        "recorded_at_utc",
        "generation_mwh",
        "consumption_mwh",
        "grid_frequency_hz",
        "ambient_temp_c",
        "sensor_status",
    }
)


@dataclass(frozen=True)
class ExtractedBatch:
    """In-memory raw batch paired with source provenance metadata."""

    source_file: str
    source_checksum: str
    records: list[tuple[int, dict[str, Any]]]


def compute_file_sha256(file_path: Path) -> str:
    """Compute a streaming SHA-256 hex digest for batch lineage and idempotency."""
    digest = hashlib.sha256()
    with file_path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _extract_csv(file_path: Path) -> list[tuple[int, dict[str, Any]]]:
    try:
        with file_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            if reader.fieldnames is None:
                raise ExtractionError(f"CSV file '{file_path}' is empty or missing a header row.")
            missing = REQUIRED_FIELDS - set(reader.fieldnames)
            if missing:
                raise ExtractionError(
                    f"CSV file '{file_path}' is missing required columns: {sorted(missing)}"
                )
            rows: list[tuple[int, dict[str, Any]]] = []
            for row_number, raw_row in enumerate(reader, start=1):
                cleaned: dict[str, Any] = {
                    key: (None if value == "" else value)
                    for key, value in raw_row.items()
                    if key is not None
                }
                rows.append((row_number, cleaned))
            return rows
    except ExtractionError:
        raise
    except (OSError, csv.Error, UnicodeDecodeError) as exc:
        raise ExtractionError(f"Failed to read CSV file '{file_path}': {exc}") from exc


def _extract_jsonl(file_path: Path) -> list[tuple[int, dict[str, Any]]]:
    rows: list[tuple[int, dict[str, Any]]] = []
    try:
        with file_path.open("r", encoding="utf-8") as fh:
            for row_number, line in enumerate(fh, start=1):
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    parsed = json.loads(stripped)
                except json.JSONDecodeError as exc:
                    raise ExtractionError(
                        f"Malformed JSON on line {row_number} of '{file_path}': {exc}"
                    ) from exc
                if not isinstance(parsed, dict):
                    raise ExtractionError(
                        f"Expected JSON object on line {row_number} of '{file_path}'."
                    )
                rows.append((row_number, parsed))
    except ExtractionError:
        raise
    except (OSError, UnicodeDecodeError) as exc:
        raise ExtractionError(f"Failed to read JSONL file '{file_path}': {exc}") from exc

    if not rows:
        raise ExtractionError(f"JSONL file '{file_path}' contains no records.")
    return rows


def extract_telemetry_file(file_path: Path) -> ExtractedBatch:
    """Read a CSV or JSONL telemetry file and return numbered raw payloads + checksum."""
    if not file_path.exists():
        raise ExtractionError(f"Input telemetry file not found: '{file_path}'")
    if not file_path.is_file():
        raise ExtractionError(f"Input path is not a regular file: '{file_path}'")

    suffix = file_path.suffix.lower()
    if suffix == ".csv":
        records = _extract_csv(file_path)
    elif suffix in {".jsonl", ".ndjson"}:
        records = _extract_jsonl(file_path)
    else:
        raise ExtractionError(
            f"Unsupported telemetry file format '{suffix}'. Expected '.csv' or '.jsonl'."
        )

    if not records:
        raise ExtractionError(f"Input telemetry file '{file_path}' has 0 data rows.")

    return ExtractedBatch(
        source_file=str(file_path),
        source_checksum=compute_file_sha256(file_path),
        records=records,
    )
