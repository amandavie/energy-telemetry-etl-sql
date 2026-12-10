"""SQLAlchemy 2.0 engine factory and SQL DDL bootstrapper for PostgreSQL and SQLite."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from energy_telemetry.config.logging import get_logger
from energy_telemetry.domain.exceptions import ConfigurationError, DatabaseLoadError

logger = get_logger(__name__)


def _ensure_sqlite_parent_dir(database_url: str) -> None:
    """Create the parent folder for file-backed SQLite URLs if it does not exist."""
    if not database_url.startswith("sqlite:///"):
        return
    raw_path = database_url.removeprefix("sqlite:///")
    if raw_path in {"", ":memory:"} or raw_path.startswith("file:"):
        return
    db_path = Path(raw_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)


def create_db_engine(database_url: str) -> Engine:
    """Create a configured SQLAlchemy Engine supporting PostgreSQL and SQLite."""
    if not database_url:
        raise ConfigurationError("database_url must be a non-empty SQLAlchemy connection string.")

    _ensure_sqlite_parent_dir(database_url)

    is_sqlite = database_url.startswith("sqlite")
    engine_kwargs: dict[str, Any] = {"future": True}
    if not is_sqlite:
        engine_kwargs["pool_pre_ping"] = True

    try:
        engine = create_engine(database_url, **engine_kwargs)
    except SQLAlchemyError as exc:
        raise ConfigurationError(f"Invalid database URL '{database_url}': {exc}") from exc

    if is_sqlite:

        @event.listens_for(engine, "connect")
        def _enable_sqlite_foreign_keys(dbapi_connection: Any, _connection_record: Any) -> None:
            cursor = dbapi_connection.cursor()
            cursor.execute("PRAGMA foreign_keys=ON;")
            cursor.close()

    return engine


def locate_sql_dir(explicit_dir: Path | None = None) -> Path:
    """Locate the repository `sql/` directory containing DDL and analytical views."""
    if explicit_dir is not None:
        if not explicit_dir.exists():
            raise ConfigurationError(f"Provided SQL directory does not exist: '{explicit_dir}'")
        return explicit_dir

    candidates = [
        Path.cwd() / "sql",
        Path(__file__).resolve().parents[3] / "sql",
        Path("/app/sql"),
    ]
    for candidate in candidates:
        if (candidate / "ddl").is_dir():
            return candidate

    raise ConfigurationError(
        "Could not locate the 'sql/ddl' directory. Run from the project root or pass sql_dir."
    )


def initialize_schema(engine: Engine, sql_dir: Path | None = None) -> None:
    """Execute dialect-appropriate DDL scripts and analytical views idempotently."""
    resolved_sql_dir = locate_sql_dir(sql_dir)
    dialect_name = engine.dialect.name

    try:
        if dialect_name == "sqlite":
            ddl_file = resolved_sql_dir / "ddl" / "001_schema_sqlite.sql"
            sql_script = ddl_file.read_text(encoding="utf-8")
            raw_conn: Any = engine.raw_connection()
            try:
                raw_conn.driver_connection.executescript(sql_script)
                raw_conn.commit()
            finally:
                raw_conn.close()
            logger.info("database_schema_initialized", dialect=dialect_name, script=str(ddl_file))

        elif dialect_name == "postgresql":
            scripts = [
                resolved_sql_dir / "ddl" / "001_schema_postgres.sql",
                resolved_sql_dir / "analytics" / "001_analytical_views.sql",
            ]
            raw_conn = engine.raw_connection()
            try:
                cursor = raw_conn.cursor()
                try:
                    for script_path in scripts:
                        cursor.execute(script_path.read_text(encoding="utf-8"))
                finally:
                    cursor.close()
                raw_conn.commit()
            finally:
                raw_conn.close()
            logger.info(
                "database_schema_initialized",
                dialect=dialect_name,
                scripts=[str(p) for p in scripts],
            )
        else:
            raise ConfigurationError(
                f"Unsupported database dialect '{dialect_name}'. Use PostgreSQL or SQLite."
            )
    except ConfigurationError:
        raise
    except Exception as exc:
        raise DatabaseLoadError(f"Failed to initialize schema for '{dialect_name}': {exc}") from exc
