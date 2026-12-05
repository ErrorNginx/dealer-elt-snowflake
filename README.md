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

_TBD — pinned versions will be listed here._

## How to run

_TBD._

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
