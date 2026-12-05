SHELL := /bin/bash
# Compose gives shell variables precedence over --env-file. Unset every key that
# .env defines so .env is always the single source of truth (a stale `export`
# in the terminal can otherwise silently override it).
ENV_KEYS := $(shell sed -nE 's/^([A-Za-z_][A-Za-z0-9_]*)=.*/\1/p' .env 2>/dev/null)
COMPOSE := env $(addprefix -u ,$(ENV_KEYS)) docker compose --env-file .env -f docker/docker-compose.yml
EXEC := $(COMPOSE) exec -T airflow-scheduler

.DEFAULT_GOAL := help
.PHONY: help check-env build up down ps logs restart test trigger deploy-sql demo-data demo dbt-deps dbt-debug \
	dbt-transform export dev-clone recovery-demo governance-proof costs dbt-docs lint stats clean clean-all

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-16s %s\n",$$1,$$2}'

check-env:
	@test -f .env || { echo "Missing .env -> cp .env.example .env and fill it in"; exit 1; }

build: check-env ## Build the Airflow image
	$(COMPOSE) build

up: check-env ## Start the stack and wait until all services are healthy
	@mkdir -p logs data exports
	$(COMPOSE) up -d --wait
	@$(MAKE) --no-print-directory dbt-deps

down: check-env ## Stop and remove containers (volumes are kept)
	$(COMPOSE) down

ps: check-env ## List services and health
	$(COMPOSE) ps

logs: check-env ## Follow logs (optionally: make logs S=airflow-scheduler)
	$(COMPOSE) logs -f --tail=100 $(S)

restart: check-env ## Restart Airflow services
	$(COMPOSE) restart airflow-apiserver airflow-scheduler airflow-dag-processor airflow-triggerer

test: check-env ## Run pytest inside the scheduler container
	$(EXEC) pytest -q /opt/airflow/project/tests

trigger: check-env ## Unpause + trigger a DAG: make trigger DAG=healthcheck_local
	@test -n "$(DAG)" || { echo "Usage: make trigger DAG=<dag_id>"; exit 1; }
	$(EXEC) airflow dags unpause $(DAG)
	$(EXEC) airflow dags trigger $(DAG)

deploy-sql: check-env ## Apply snowflake/10_objects.sql, 20_bronze.sql, 40_transform_grants.sql (R_PIPELINE_ADMIN)
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh snowflake_deploy_objects

DAYS ?= 2026-12-01 2026-12-02 2026-12-03
demo-data: check-env ## Generate + ingest business days in order: make demo-data DAYS="2026-12-01 2026-12-02"
	@export AIRFLOW_EXEC='$(EXEC)'; for d in $(DAYS); do \
		scripts/run_dag.sh generate_daily $$d && scripts/run_dag.sh ingest_sources $$d || exit 1; done

demo: check-env ## Full chain per day: generate -> ingest -> dbt (Cosmos) -> finance export
	@export AIRFLOW_EXEC='$(EXEC)'; for d in $(DAYS); do \
		scripts/run_dag.sh generate_daily $$d && scripts/run_dag.sh ingest_sources $$d && \
		scripts/run_dag.sh dbt_transform && scripts/run_dag.sh export_finance $$d || exit 1; done

dbt-deps: check-env ## Install dbt packages (dbt_utils) into dbt/dbt_packages
	$(EXEC) bash -c 'cd /opt/airflow/project/dbt && $$DBT_EXECUTABLE_PATH deps --quiet'

dbt-transform: check-env ## Run the Cosmos dbt DAG once
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh dbt_transform

export: check-env ## Finance CSV + manifest for one day: make export DAY=2026-12-03
	@test -n "$(DAY)" || { echo "Usage: make export DAY=YYYY-MM-DD"; exit 1; }
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh export_finance $(DAY)

dev-clone: check-env ## (Re)create DEALER_DEV as a zero-copy clone of DEALER_PROD
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh snowflake_dev_clone

recovery-demo: check-env ## Time Travel demo: delete + restore, drop + undrop
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh snowflake_recovery_demo

governance-proof: check-env ## Query the secure view as R_TRANSFORMER and as R_ANALYST
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh governance_proof

costs: check-env ## Credits from ACCOUNT_USAGE (needs SNOWFLAKE.USAGE_VIEWER, see 02_delivery_grants.sql)
	$(EXEC) python -m ingestion.cost_report

lint: ## ruff + sqlfluff + actionlint (GitHub workflows) in throwaway containers
	docker run --rm -v "$$PWD":/src:ro -w /src python:3.12-slim bash -c \
		'pip install -q --root-user-action=ignore ruff==0.17.6 sqlfluff==4.6.0 && ruff check --no-cache . && sqlfluff lint snowflake dbt/models dbt/tests'
	docker run --rm -v "$$PWD":/repo:ro -w /repo rhysd/actionlint:1.7.12 -no-color -oneline

dbt-docs: check-env ## dbt docs with the real Snowflake catalog -> open dbt/target/static_index.html
	$(EXEC) bash -c 'cd /opt/airflow/project/dbt && $$DBT_EXECUTABLE_PATH docs generate --static --quiet'
	@echo "Open in your browser: file://$$PWD/dbt/target/static_index.html"

dbt-debug: check-env ## Check dbt profile + Snowflake connection (target prod)
	$(EXEC) bash -c 'cd /opt/airflow/project/dbt && $$DBT_EXECUTABLE_PATH debug'

stats: ## One-shot RAM/CPU snapshot of this project's containers
	@docker stats --no-stream --format 'table {{.Name}}\t{{.MemUsage}}\t{{.MemPerc}}\t{{.CPUPerc}}' \
		$$(docker ps -q --filter label=com.docker.compose.project=dealer-elt)

clean: check-env ## Stop and remove containers + orphans (volumes are kept)
	$(COMPOSE) down --remove-orphans

clean-all: check-env ## DANGER: also delete volumes (Postgres data). Asks for confirmation.
	@read -r -p "Delete ALL dealer-elt volumes incl. Postgres data? Type 'yes': " ans; \
	if [ "$$ans" = "yes" ]; then $(COMPOSE) down -v --remove-orphans; else echo "Aborted."; fi
