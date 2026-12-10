"""Allow executing the CLI via `python -m energy_telemetry`."""

from energy_telemetry.cli.main import main

if __name__ == "__main__":
    raise SystemExit(main())
