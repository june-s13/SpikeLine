# Developer shortcuts (Linux, macOS, WSL or Git Bash). Windows PowerShell users: run the
# commands after the colons directly; README.md lists them.
PY ?= python
RAW ?= ..

.PHONY: setup lint format test test-unit test-integration fixtures pipeline dq docs dashboard \
        stream-local docker-build up stream down clean

setup:            ## install the project with dev, streaming and dashboard extras
	$(PY) -m pip install -e ".[dev,streaming,dashboard]"

lint:             ## ruff lint + format check
	ruff check . && ruff format --check .

format:
	ruff format . && ruff check --fix .

test: lint        ## all tests (unit + integration on synthetic data)
	$(PY) -m pytest

test-unit:
	$(PY) -m pytest -m "not integration"

test-integration:
	$(PY) -m pytest -m integration

fixtures:         ## write synthetic raw data to ./fixtures_raw
	vct fixtures --out fixtures_raw

pipeline:         ## full run on the real data in $(RAW)
	VCT_RAW_DIR=$(RAW) vct run

dq:               ## rebuild the data quality report from the latest run
	vct dq report

docs:             ## dbt docs + docs/data_dictionary.md
	vct docs

dashboard:
	streamlit run dashboard/app.py

stream-local:     ## streaming demo without Docker (JSONL instead of Kafka)
	vct stream produce --latest 3 --speed 0 --out lake/streaming/events.jsonl
	vct stream consume --source-file lake/streaming/events.jsonl

docker-build:
	docker compose build

up:               ## Airflow (8080) + dashboard (8501)
	docker compose --profile orchestration up -d airflow dashboard

stream:           ## Kafka + replay producer + consumer
	docker compose --profile streaming up -d kafka producer consumer

down:
	docker compose --profile orchestration --profile streaming --profile batch down

clean:
	rm -rf lake reports fixtures_raw .pytest_cache .ruff_cache dbt/target dbt/logs
