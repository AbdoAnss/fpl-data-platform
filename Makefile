.DEFAULT_GOAL := help

SEASON ?= 2026-27
SLOT ?= $(shell date -u +%Y-%m-%dT%H:00:00Z)
DATE ?= $(shell date -u +%Y-%m-%d)
SILVER_PATH ?= .local/silver/silver_player_snapshots
FIXTURES_PATH ?= .local/silver/silver_fixtures
PERFORMANCES_PATH ?= .local/silver/silver_player_performances
PLAYER_ID ?=
PLAYER_LIMIT ?= 20
DATABRICKS_EXPORT ?= .local/databricks/$(SEASON)/$(DATE)
DATABRICKS_DATASET ?= snapshots
DATABRICKS_PROFILE ?= fpl-learning
DBT_ARGS ?= debug
export FPL_S3_ENDPOINT ?= http://127.0.0.1:8333
export FPL_S3_BUCKET ?= fpl-data
export AWS_ACCESS_KEY_ID ?= fpl-local
export AWS_SECRET_ACCESS_KEY ?= fpl-local-secret
export AWS_DEFAULT_REGION ?= us-east-1

.PHONY: help up down build ingest ingest-player-history ingest-player-histories test inspect airflow-up test-airflow silver silver-query silver-fixtures silver-performances test-silver databricks-export dbt

help:
	@printf '%s\n' 'make up            Start local S3 storage' \
		'make ingest        Capture bootstrap and fixtures in the same UTC slot' \
		'make ingest-player-history PLAYER_ID=12  Capture one player history' \
		'make ingest-player-histories  Capture 20 histories using the bootstrap at SLOT' \
		'make inspect       List Bronze objects (or inspect one with KEY=...)' \
		'make airflow-up    Build and start local Airflow and S3' \
		'make silver        Build or replay one UTC day into Silver' \
		'make silver-query  Show observed player price changes' \
		'make silver-fixtures  Update the latest fixture states from one UTC day' \
		'make silver-performances  Update player-per-fixture rows from one UTC day' \
		'make databricks-export  Freeze a Bronze day and its local Silver result' \
		'make dbt           Check the dbt connection, or set DBT_ARGS for another command' \
		'make down          Stop local services' \
		'make test          Check the uv lockfile and run Go tests' \
		'make test-airflow  Run the DAG tests in the Airflow image' \
		'make test-silver   Run local Spark and Delta Lake tests'

up:
	docker compose up --wait --wait-timeout 75

down:
	docker compose --profile orchestration down

airflow-up:
	FPL_SEASON="$(SEASON)" docker compose --profile orchestration up \
		-d --build --wait --wait-timeout 180

test-airflow:
	docker compose --profile orchestration build airflow
	docker compose --profile orchestration run --no-deps --rm \
		-e PYTHONPATH=/opt/airflow/dags:/opt/airflow/project airflow \
		python -m unittest discover -s /opt/airflow/tests -v

build:
	mkdir -p bin
	cd ingestion && go build -o ../bin/fpl-ingest ./cmd/fpl-ingest

ingest: build
	@slot="$(SLOT)"; \
		bin/fpl-ingest bootstrap --season "$(SEASON)" --slot "$$slot" && \
		bin/fpl-ingest fixtures --season "$(SEASON)" --slot "$$slot"

ingest-player-history: build
	bin/fpl-ingest player-history --id "$(PLAYER_ID)" --season "$(SEASON)" --slot "$(SLOT)"

ingest-player-histories: build
	uv run --locked python -m infrastructure.ingest_player_histories \
		--season "$(SEASON)" --slot "$(SLOT)" --limit "$(PLAYER_LIMIT)"

test:
	uv lock --check
	cd ingestion && go test -race ./...

inspect:
	uv run --locked python -m infrastructure.inspect_bronze $(if $(KEY),"$(KEY)")

silver:
	uv run --locked --group silver python -m spark.jobs.player_snapshots \
		--season "$(SEASON)" --date "$(DATE)" --target "$(SILVER_PATH)"

silver-query:
	uv run --locked --group silver python -m spark.jobs.query_player_snapshots --target "$(SILVER_PATH)"

silver-fixtures:
	uv run --locked --group silver python -m spark.jobs.fixtures \
		--season "$(SEASON)" --date "$(DATE)" --target "$(FIXTURES_PATH)"

silver-performances:
	uv run --locked --group silver python -m spark.jobs.player_performances \
		--season "$(SEASON)" --date "$(DATE)" --target "$(PERFORMANCES_PATH)"

test-silver:
	uv run --locked --group silver python -m unittest discover -s spark/tests -v

databricks-export:
	uv run --locked --group silver python -m spark.jobs.export_databricks_sample \
		--season "$(SEASON)" --date "$(DATE)" --dataset "$(DATABRICKS_DATASET)" --output "$(DATABRICKS_EXPORT)"

dbt:
	@token=$$(databricks auth token --profile "$(DATABRICKS_PROFILE)" -o json | \
		python3 -c 'import json, sys; print(json.load(sys.stdin)["access_token"])') && \
		DBT_ENV_SECRET_DATABRICKS_TOKEN="$$token" DBT_LOG_PATH=dbt/logs \
		uv run --locked --group dbt dbt $(DBT_ARGS) --project-dir dbt --profiles-dir .local/dbt
