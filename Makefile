SHELL := /bin/bash
# Compose gives shell variables precedence over --env-file. Unset every key that
# .env defines so .env is always the single source of truth (a stale `export`
# in the terminal can otherwise silently override it).
ENV_KEYS := $(shell sed -nE 's/^([A-Za-z_][A-Za-z0-9_]*)=.*/\1/p' .env 2>/dev/null)
COMPOSE := env $(addprefix -u ,$(ENV_KEYS)) docker compose --env-file .env -f docker/docker-compose.yml
EXEC := $(COMPOSE) exec -T airflow-scheduler

.DEFAULT_GOAL := help
.PHONY: help check-env build up down ps logs restart test trigger deploy-sql demo-data dbt-debug stats clean clean-all

help: ## Show available targets
	@grep -hE '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  %-10s %s\n",$$1,$$2}'

check-env:
	@test -f .env || { echo "Missing .env -> cp .env.example .env and fill it in"; exit 1; }

build: check-env ## Build the Airflow image
	$(COMPOSE) build

up: check-env ## Start the stack and wait until all services are healthy
	@mkdir -p logs
	$(COMPOSE) up -d --wait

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

deploy-sql: check-env ## Apply snowflake/10_objects.sql + 20_bronze.sql (role R_PIPELINE_ADMIN)
	AIRFLOW_EXEC='$(EXEC)' scripts/run_dag.sh snowflake_deploy_objects

DAYS ?= 2026-12-01 2026-12-02 2026-12-03
demo-data: check-env ## Generate + ingest business days in order: make demo-data DAYS="2026-12-01 2026-12-02"
	@export AIRFLOW_EXEC='$(EXEC)'; for d in $(DAYS); do \
		scripts/run_dag.sh generate_daily $$d && scripts/run_dag.sh ingest_sources $$d || exit 1; done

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
