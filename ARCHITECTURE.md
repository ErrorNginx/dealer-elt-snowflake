# Architecture

> Portfolio demo — synthetic data, not client work.

## Overview

```mermaid
flowchart LR
  subgraph PC["Local PC — Docker Compose"]
    GEN["generator/<br/>dealer files + workshop simulation"]
    FILES[("data/landing/<br/>CSV · XLSX · JSON · Parquet")]
    PG[("Postgres 16<br/>workshop_oltp")]
    API["Frankfurter API<br/>(ECB rates)"]
    AF["Airflow 3.4<br/>LocalExecutor"]
    EXP[("exports/finance/<br/>CSV + manifest")]
  end

  subgraph SF["Snowflake — DEALER_PROD (Standard Edition, AWS Jakarta)"]
    STG["LANDING<br/>internal stages + file formats"]
    LTAB["LANDING.OLTP_* / FX_RATES<br/>dlt change log"]
    STRM["Streams<br/>(append-only)"]
    TASK["Task + stored procedure<br/>MERGE latest per key"]
    BR[("BRONZE<br/>8 Iceberg tables")]
    SI[("SILVER<br/>stg_* + snapshot (native)")]
    GO[("GOLD<br/>dims · facts · aggregates<br/>Dynamic Table · secure view")]
    EX["EXPORT<br/>@STG_FINANCE"]
  end

  GEN --> FILES & PG
  FILES -- "PUT + DELETE/COPY INTO" --> STG --> BR
  PG -- "dlt incremental (updated_at)" --> LTAB
  API -- "fetch + dlt" --> LTAB
  LTAB --> STRM --> TASK --> BR
  BR -- "dbt via Cosmos" --> SI --> GO
  GO -- "COPY INTO @stage" --> EX -- "GET" --> EXP
  AF -.orchestrates.-> GEN & FILES & PG & API & SI & EX
```

Analogy: BRONZE is the warehouse's **receiving dock** — every delivery is kept
exactly as it arrived, labelled with who sent it and when. SILVER is the
**sorting room** where damaged and duplicated items are fixed or set aside.
GOLD is the **shop floor**: tidy shelves that finance and analysts use.

## Layers

| Layer | Storage | Written by | Content |
|---|---|---|---|
| LANDING | stages + native tables | Airflow (PUT), dlt | raw files, raw JSON, dlt change log of the workshop DB and FX |
| BRONZE | **Iceberg** (Snowflake-managed) | `COPY INTO`, task `MERGE` | file rows as raw `VARCHAR` + lineage columns; workshop/FX as latest row per key |
| SILVER | native (transient) tables | dbt | typed, deduplicated, WIB timestamps, dealer formats unified; PII lives here only |
| GOLD | native tables, 1 Dynamic Table, 1 secure view | dbt | `dim_*` (SCD2 for customer and part price), `fct_*` (incremental), `agg_*` |
| EXPORT | internal stage | Airflow | daily finance CSV + `manifest.json` |
| META | native tables | Airflow, dbt | `PIPELINE_RUNS` (every load/export), `DQ_RESULTS` (every dbt test) |

## DAGs

| DAG | Trigger | What it does |
|---|---|---|
| `generate_daily` | per business day | writes the 7 file feeds + `dirty_labels.json`, simulates one day in Postgres |
| `ingest_sources` | per business day | 7 mapped file loads, dlt OLTP + FX, deploys streams/task, `EXECUTE TASK ... AWAIT`, BRONZE key check |
| `dbt_transform` | after ingest | Cosmos `DbtTaskGroup` (one task per model/snapshot, `dbt build`; multi-parent tests detached), source freshness, governance test |
| `export_finance` | per business day | refreshes the Dynamic Table, unloads CSV, GETs it, writes and uploads the manifest |
| `snowflake_deploy_objects` | manual | applies `10_objects.sql`, `20_bronze.sql`, `40_transform_grants.sql` |
| `snowflake_dev_clone` | manual | `DEALER_DEV` = zero-copy clone, count comparison, `dbt build --target dev` isolation check |
| `snowflake_recovery_demo` | manual | Time Travel delete/restore + DROP/UNDROP |
| `governance_proof` | manual | same secure-view query as `R_TRANSFORMER` and `R_ANALYST` |
| `snowflake_healthcheck`, `healthcheck_local` | manual | connectivity checks |

`make demo DAYS="..."` runs `generate_daily → ingest_sources → dbt_transform →
export_finance` for each day, in order.

## Idempotency (safe reruns)

| Step | Mechanism |
|---|---|
| Generator files | deterministic per (seed, day): same bytes on every run |
| Workshop simulation | `workshop.sim_runs`: a simulated day is skipped; days must go forward |
| File loads | `PUT OVERWRITE` + one transaction: `DELETE` the (source, day) rows, then `COPY ... FORCE = TRUE` |
| dlt (Postgres, FX) | incremental cursor on `updated_at`; append-only change log |
| LANDING → BRONZE | `MERGE` with `QUALIFY ROW_NUMBER()` = latest version per key |
| `fct_parts_sales` | `delete+insert` on `business_date` for every day reloaded since the last run |
| `fct_service_*` | `merge` on the primary key for rows merged since the last run |
| Snapshot | dbt `timestamp` strategy on `updated_at` (no new version without a change) |
| Export | `REMOVE` stage folder + `COPY ... OVERWRITE`; local folder emptied first |

Measured: rerunning the full chain for 2026-12-05 left every BRONZE/SILVER/GOLD
count unchanged and produced a byte-identical CSV (same SHA-256).

## Access control

| Role | Used by | Can |
|---|---|---|
| `R_PIPELINE_ADMIN` | `snowflake_admin` connection | owns DEALER_PROD objects, deploys DDL, owns the task, creates DEALER_DEV |
| `R_LOADER` | `snowflake_loader`, dlt | write LANDING + BRONZE, append to `META.PIPELINE_RUNS` |
| `R_TRANSFORMER` | `snowflake_default`, dbt | read BRONZE, own SILVER/GOLD models, write EXPORT stage |
| `R_ANALYST` | `snowflake_analyst` (proof only) | read GOLD; PII only masked through `V_CUSTOMER_SAFE` |

PII (`full_name`, `phone`, `email`, `plate_no`) never reaches a GOLD table: a
singular dbt test (`assert_no_pii_in_gold_tables`) fails the run if one does.
Every connection uses `DEFAULT_SECONDARY_ROLES = ()`, so a session has exactly
one role.

## Design decisions

- **Streams sit on LANDING, not on BRONZE.** The Snowflake docs do not list
  streams on Snowflake-managed Iceberg tables, so the project does not rely on it.
- **The task stays suspended**; Airflow runs it with `EXECUTE TASK ... AWAIT`.
  One orchestrator decides when work happens, and no schedule spends credits
  between runs.
- **XLSX → Parquet in Airflow** because Snowflake cannot read Excel.
- **Dynamic Table with `TARGET_LAG = '1 day'`**, refreshed explicitly by dbt and
  by the export, so the feed is current without frequent background refreshes.
  Snowflake chose `FULL` refresh mode for it (outer join + aggregates).
- **dbt in its own virtualenv**, called by Cosmos as a subprocess; packages are
  installed once (`make dbt-deps`), not on every task.
- **Transient dbt tables** (dbt-snowflake default): no Fail-safe storage cost;
  Time Travel (1 day on Standard) still works, as the recovery demo shows.
