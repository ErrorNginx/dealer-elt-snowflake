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

Work in progress.

| Block | Scope | State |
|---|---|---|
| 1 | Docker stack (Airflow 3.4 + Postgres, LocalExecutor) | done |
| 2 | Snowflake account setup: roles, warehouses, resource monitor, key-pair service user | done |
| 3 | Synthetic sources: multi-format dealer files with labelled dirty data, workshop OLTP DB, FX API | done |
| 4 | Extract-load: files → stage → `COPY INTO` → BRONZE (Iceberg); Postgres + API via dlt; Streams & Tasks `MERGE`; idempotent reruns | done |
| 5 | dbt SILVER → GOLD with Cosmos | next |
| 6–7 | Delivery (exports, governance) and polish | planned |

## Architecture

Implemented so far (Blocks 3–4):

```
generate_daily DAG                      ingest_sources DAG
------------------                      ------------------
dealer files (csv/xlsx/json/parquet) -> PUT @STG_DEALER_FILES -> DELETE + COPY INTO -> BRONZE.DEALER_PARTS_SALES,
  + dirty_labels.json                                                                   PARTS_CATALOG, DEALERS   (Iceberg)
workshop Postgres (status changes)   -> dlt incremental (updated_at) -> LANDING.OLTP_* --stream--> task MERGE -> BRONZE.CUSTOMERS, VEHICLES,
                                                                                                                SERVICE_WORK_ORDERS, SERVICE_LINES
Frankfurter (ECB rates)              -> raw JSON @STG_FX + dlt        -> LANDING.FX_RATES --stream--> task MERGE -> BRONZE.FX_RATES
                                                                                                   -> check_bronze (unique keys)
```

Every step is safe to rerun for the same business day: file loads replace the
day's rows in one transaction, dlt keeps an incremental cursor, the `MERGE`
keeps the latest row per key, and the generator skips days already simulated.
See [DATA_SOURCES.md](DATA_SOURCES.md) and
[SNOWFLAKE_FEATURES.md](SNOWFLAKE_FEATURES.md).

## Tech stack

| Component | Version | Notes |
|---|---|---|
| Apache Airflow | 3.4.0 (image `apache/airflow:3.4.0-python3.12`) | LocalExecutor, official constraints file |
| Python | 3.12 | |
| Snowflake provider | 6.20.0 | pinned to Airflow 3.4.0 constraints |
| Postgres provider | 7.1.1 | pinned to Airflow 3.4.0 constraints |
| Astronomer Cosmos | 1.16.0 | supports Airflow 3.4, dbt Core 1.8–1.12 |
| dlt | 1.33.0 | extras: snowflake, postgres |
| Faker | 40.69.0 | `id_ID` locale for synthetic customers |
| pandas / pyarrow / openpyxl | 3.1.0 / 25.0.1 / 3.1.5 | file generation and XLSX → Parquet |
| dbt-core / dbt-snowflake | 1.12.8 / 1.12.6 | isolated venv `/opt/dbt_venv` |
| Postgres | 16.16 | Airflow metadata + `workshop_oltp` source DB |

## How to run

Requirements: Docker Engine + Compose v2, GNU make, `openssl`, and a Snowflake
account prepared with `snowflake/00_account_setup.sql` (run by an admin in
Snowsight; see the comments in that file).

```bash
cp .env.example .env          # fill in every CHANGE_ME value
git config core.hooksPath .githooks   # enable the gitleaks pre-commit hook
make build                    # build the Airflow image
make up                       # start and wait until healthy
open http://localhost:8085    # Airflow UI (credentials from .env)
make test                     # pytest inside the container (DAGs, generator, COPY builder)
make trigger DAG=healthcheck_local
make deploy-sql               # create Snowflake objects + BRONZE Iceberg tables
make demo-data                # generate + ingest 2026-12-01..03 (or DAYS="2026-12-04")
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
