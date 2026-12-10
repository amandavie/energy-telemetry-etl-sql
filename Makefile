.PHONY: install lint format test generate init-db run-etl report docker-up docker-demo docker-down

install:
	pip install -e ".[dev]"

lint:
	ruff check src tests
	ruff format --check src tests

format:
	ruff format src tests
	ruff check --fix src tests

test:
	pytest --cov=energy_telemetry --cov-report=term-missing

generate:
	energy-etl generate --days 7 --seed 42 --output data/telemetry_sample.csv

init-db:
	energy-etl init-db

run-etl:
	energy-etl run --input data/telemetry_sample.csv

report:
	energy-etl report

docker-up:
	docker compose up -d postgres

docker-demo:
	docker compose up -d postgres
	docker compose --profile run run --rm etl generate --days 7 --seed 42 --output /app/data/telemetry_sample.csv
	docker compose --profile run run --rm etl run --input /app/data/telemetry_sample.csv
	docker compose --profile run run --rm etl report

docker-down:
	docker compose down -v
