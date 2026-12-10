"""CLI entrypoint (`energy-etl`) exposing generate, init-db, run, and report commands."""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Literal, cast

from energy_telemetry.config.logging import configure_logging, get_logger
from energy_telemetry.config.settings import DataQualityConfig, Settings
from energy_telemetry.domain.exceptions import TelemetryETLError
from energy_telemetry.ingestion.generator import GenerationConfig, generate_synthetic_telemetry
from energy_telemetry.pipeline.orchestrator import TelemetryETLPipeline
from energy_telemetry.storage.database import create_db_engine, initialize_schema
from energy_telemetry.storage.repository import TelemetryRepository

logger = get_logger(__name__)


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="energy-etl",
        description="Energy Telemetry ETL Pipeline, Data Quality Engine & SQL Warehouse CLI.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    # Subcommand: generate
    gen = subparsers.add_parser(
        "generate",
        help="Generate a reproducible synthetic energy telemetry dataset (CSV or JSONL).",
    )
    gen.add_argument("--days", type=int, default=7, help="Number of days to simulate (default: 7).")
    gen.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Random seed (default: ETL_DEFAULT_SEED).",
    )
    gen.add_argument(
        "--anomaly-rate",
        type=float,
        default=0.05,
        help="Fraction of readings injected with DQ faults (default: 0.05).",
    )
    gen.add_argument(
        "--duplicate-rate",
        type=float,
        default=0.02,
        help="Fraction of valid readings duplicated to test deduplication (default: 0.02).",
    )
    gen.add_argument(
        "--format",
        dest="file_format",
        choices=["csv", "jsonl"],
        default="csv",
        help="Output file format (default: csv).",
    )
    gen.add_argument(
        "--output",
        type=Path,
        default=Path("data/telemetry_sample.csv"),
        help="Output file path (default: data/telemetry_sample.csv).",
    )

    # Subcommand: init-db
    init_cmd = subparsers.add_parser(
        "init-db",
        help="Initialize Star Schema tables, quarantine store, and analytical SQL views.",
    )
    init_cmd.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Override ETL_DATABASE_URL.",
    )

    # Subcommand: run
    run_cmd = subparsers.add_parser(
        "run",
        help="Execute the ETL pipeline on a raw CSV or JSONL telemetry file.",
    )
    run_cmd.add_argument(
        "--input",
        dest="input_path",
        type=Path,
        required=True,
        help="Path to raw telemetry file (.csv or .jsonl).",
    )
    run_cmd.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Override ETL_DATABASE_URL.",
    )
    run_cmd.add_argument(
        "--max-quarantine-ratio",
        type=float,
        default=None,
        help="Override maximum allowed quarantine ratio before failing the batch (0.0-1.0).",
    )
    run_cmd.add_argument(
        "--auto-init",
        action="store_true",
        help="Ensure database schema is initialized before running the pipeline.",
    )

    # Subcommand: report
    report_cmd = subparsers.add_parser(
        "report",
        help="Display an operational KPI and Data Quality summary from the warehouse.",
    )
    report_cmd.add_argument(
        "--database-url",
        type=str,
        default=None,
        help="Override ETL_DATABASE_URL.",
    )
    report_cmd.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output the report as machine-readable JSON.",
    )

    return parser


def _print_human_report(report: dict[str, object]) -> None:
    print("\n=== Energy Telemetry Warehouse Report ===")
    runs = cast(list[dict[str, object]], report.get("recent_runs", []))
    assets = cast(list[dict[str, object]], report.get("asset_summary", []))
    dq_rows = cast(list[dict[str, object]], report.get("dq_summary", []))

    print("\nRecent Pipeline Runs:")
    if not runs:
        print("  (no runs recorded yet)")
    for run in runs:
        print(
            f"  - {run['run_id']} | status={run['status']} | extracted={run['rows_extracted']} "
            f"| valid={run['rows_valid']} | quarantined={run['rows_quarantined']} "
            f"| deduped={run['rows_deduplicated']} | loaded={run['rows_loaded']} "
            f"| pass_rate={run['dq_pass_rate_pct']}%"
        )

    print("\nAsset Portfolio KPIs:")
    if not assets:
        print("  (no validated telemetry loaded yet)")
    for asset in assets:
        print(
            f"  - {asset['asset_id']} ({asset['asset_type']}, {asset['region']}): "
            f"hours={asset['total_hours']}, gen={asset['generation_mwh']} MWh, "
            f"cons={asset['consumption_mwh']} MWh, net={asset['net_energy_mwh']} MWh, "
            f"avg_cf={asset['avg_cf_pct']}%"
        )

    print("\nData Quality Violations (Quarantine):")
    if not dq_rows:
        print("  (0 quarantined records)")
    for item in dq_rows:
        print(f"  - {item['rule_codes']}: {item['total_violations']} record(s)")
    print()


def main(argv: Sequence[str] | None = None) -> int:
    """Parse CLI arguments, execute the requested command, and return an OS exit code."""
    settings = Settings()
    configure_logging(level=settings.log_level, log_format=settings.log_format)

    parser = _build_parser()
    args = parser.parse_args(argv)

    try:
        if args.command == "generate":
            seed = settings.default_seed if args.seed is None else args.seed
            gen_config = GenerationConfig(
                days=args.days,
                seed=seed,
                anomaly_rate=args.anomaly_rate,
                duplicate_rate=args.duplicate_rate,
                file_format=cast(Literal["csv", "jsonl"], args.file_format),
            )
            row_count = generate_synthetic_telemetry(output_path=args.output, config=gen_config)
            logger.info(
                "synthetic_telemetry_generated",
                output=str(args.output),
                rows_written=row_count,
                seed=seed,
                days=args.days,
                file_format=args.file_format,
            )
            return 0

        database_url = args.database_url or settings.database_url
        engine = create_db_engine(database_url)

        try:
            if args.command == "init-db":
                initialize_schema(engine)
                return 0

            if args.command == "run":
                if args.auto_init:
                    initialize_schema(engine)
                dq_cfg: DataQualityConfig = settings.dq
                if args.max_quarantine_ratio is not None:
                    dq_cfg = dq_cfg.model_copy(
                        update={"max_quarantine_ratio": args.max_quarantine_ratio}
                    )
                pipeline = TelemetryETLPipeline(engine=engine, dq_config=dq_cfg)
                summary = pipeline.run(input_path=args.input_path)
                print(
                    f"Run {summary.run_id} {summary.status.value}: "
                    f"extracted={summary.rows_extracted}, valid={summary.rows_valid}, "
                    f"quarantined={summary.rows_quarantined}, deduped={summary.rows_deduplicated}, "
                    f"loaded={summary.rows_loaded} (pass_rate={summary.dq_pass_rate_pct}%)"
                )
                return 0

            if args.command == "report":
                repo = TelemetryRepository(engine)
                report = repo.fetch_operational_report()
                if args.as_json:
                    print(json.dumps(report, indent=2, default=str))
                else:
                    _print_human_report(report)
                return 0
        finally:
            engine.dispose()

        return 0

    except (TelemetryETLError, ValueError) as exc:
        logger.error("cli_command_failed", command=args.command, error=str(exc))
        print(f"Error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
