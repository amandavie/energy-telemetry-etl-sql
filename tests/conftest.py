"""Shared pytest fixtures for unit and integration tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy.engine import Engine

from energy_telemetry.config.settings import DataQualityConfig
from energy_telemetry.domain.models import AssetMetadata
from energy_telemetry.ingestion.assets import DEFAULT_ASSET_CATALOG, get_asset_catalog_map
from energy_telemetry.storage.database import create_db_engine, initialize_schema


@pytest.fixture()
def dq_config() -> DataQualityConfig:
    """Default Data Quality configuration."""
    return DataQualityConfig()


@pytest.fixture()
def asset_catalog_map() -> dict[str, AssetMetadata]:
    """Asset catalog indexed by asset_id."""
    return get_asset_catalog_map(DEFAULT_ASSET_CATALOG)


@pytest.fixture()
def sqlite_engine(tmp_path: Path) -> Iterator[Engine]:
    """Isolated, freshly initialized SQLite warehouse engine per test."""
    db_file = tmp_path / "test_warehouse.db"
    engine = create_db_engine(f"sqlite:///{db_file.as_posix()}")
    initialize_schema(engine)
    try:
        yield engine
    finally:
        engine.dispose()
