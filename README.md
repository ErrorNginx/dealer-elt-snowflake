# Dealer ELT on Snowflake

> **Portfolio demo — synthetic data, not client work.**

An end-to-end ELT platform for a fictional automotive dealer & spare-parts network.
It ingests multi-format daily dealer files (CSV / XLSX / JSON / Parquet), an
operational Postgres workshop database (incremental) and a public FX-rate API into
a Snowflake medallion architecture — an Iceberg bronze layer (lakehouse) feeding
native silver and gold layers (warehouse) — models the data with tested dbt
(orchestrated by Airflow 3 + Astronomer Cosmos), and delivers governed marts plus
daily CSV feeds for finance, with cost guardrails (XS warehouses, auto-suspend,
resource monitors).

## Status

Work in progress. Sections below will be filled in as each block is completed.

## Architecture

_TBD — see `ARCHITECTURE.md` (coming soon)._

## Tech stack

| Component | Version | Notes |
|---|---|---|
| Apache Airflow | 3.4.0 (image `apache/airflow:3.4.0-python3.12`) | LocalExecutor, official constraints file |
| Python | 3.12 | |
| Snowflake provider | 6.20.0 | pinned to Airflow 3.4.0 constraints |
| Postgres provider | 7.1.1 | pinned to Airflow 3.4.0 constraints |
| Astronomer Cosmos | 1.16.0 | supports Airflow 3.4, dbt Core 1.8–1.12 |
| dlt | 1.33.0 | extras: snowflake, postgres |
| dbt-core / dbt-snowflake | 1.12.8 / 1.12.6 | isolated venv `/opt/dbt_venv` |
| Postgres | 16.16 | Airflow metadata + `workshop_oltp` source DB |

## How to run

Requirements: Docker Engine + Compose v2, GNU make, `openssl`.

```bash
cp .env.example .env          # fill in every CHANGE_ME value
git config core.hooksPath .githooks   # enable the gitleaks pre-commit hook
make build                    # build the Airflow image
make up                       # start and wait until healthy
open http://localhost:8085    # Airflow UI (credentials from .env)
make test                     # DAG integrity tests inside the container
make trigger DAG=healthcheck_local
make stats                    # RAM / CPU snapshot
make down                     # stop (data volumes are kept)
```

Measured memory footprint: see [docs/RESOURCE_USAGE.md](docs/RESOURCE_USAGE.md).

## Repository layout

```
docker/       Docker Compose stack (Airflow 3 + Postgres) and image build files
config/       Config-driven source definitions
generator/    Synthetic dealer data generator
oltp/         Workshop (OLTP) database schema and status simulation
ingestion/    dlt pipelines and file loaders (PUT / COPY INTO)
dags/         Airflow DAGs
dbt/          dbt project (silver / gold models, snapshots, tests)
snowflake/    Snowflake DDL scripts (account setup, objects, teardown)
tests/        pytest suite
docs/         Diagrams, screenshots, resource notes
secrets/      Local-only key material (git-ignored, see secrets/README.md)
```

## Limitations

_TBD (Snowflake Standard Edition, trial account)._

## License

MIT — see [LICENSE](LICENSE).
