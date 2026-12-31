.PHONY: env up down build shell test run pipeline data logs

env:            ## create .env from the example (local-only demo credentials)
	@test -f .env || cp .env.example .env

up: env         ## Postgres + Airflow
	docker compose up -d --build

down:
	docker compose --profile tools down

build: env      ## build the EMR-local image
	docker compose --profile tools build emr-local

shell: env      ## interactive shell inside EMR-local
	docker compose --profile tools run --rm emr-local bash

test: env       ## unit tests (contracts + transformations) inside EMR-local
	docker compose --profile tools run --rm emr-local python3 -m pytest -q tests

BATCH ?= 2026-12-20

run: env        ## run one job by hand, e.g. make run JOB=raw_to_bronze ENTITY=orders
	docker compose --profile tools run --rm emr-local python3 -m jobs.$(JOB) $(if $(ENTITY),--entity $(ENTITY)) --batch-date $(BATCH)

pipeline: env   ## run the whole pipeline by hand, without Airflow
	for entity in customers orders; do \
	  $(MAKE) run JOB=raw_to_bronze ENTITY=$$entity && $(MAKE) run JOB=bronze_to_silver ENTITY=$$entity || exit 1; \
	done
	$(MAKE) run JOB=silver_to_gold && $(MAKE) run JOB=gold_to_mirror && $(MAKE) run JOB=publish_to_serving

data:           ## regenerate the sample raw files
	python app/scripts/generate_raw_data.py

logs:
	docker compose logs -f airflow
