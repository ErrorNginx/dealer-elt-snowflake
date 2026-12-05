# Data sources

All data is **synthetic** (generated with a fixed seed, `config/sources.yaml` →
`business.seed`). Dealer names and codes are fictional; vehicle make is
`GENERIC`. Every source is defined in [`config/sources.yaml`](config/sources.yaml),
which both the generator and the loaders read.

| Source | Type | Delivered as | Extract / load | Lands in |
|---|---|---|---|---|
| HQ dealer master | file | JSON, daily | PUT → `COPY INTO` | `BRONZE.DEALERS` |
| HQ parts catalog | file | CSV, daily (prices change over time) | PUT → `COPY INTO` | `BRONZE.PARTS_CATALOG` |
| 5 dealers' parts sales | file | CSV / XLSX / JSON / Parquet, daily | PUT → `COPY INTO` | `BRONZE.DEALER_PARTS_SALES` |
| Workshop DB (Postgres) | OLTP | 4 tables, rows change status | dlt incremental (`updated_at`) → `LANDING.OLTP_*` → stream + task `MERGE` | `BRONZE.CUSTOMERS`, `VEHICLES`, `SERVICE_WORK_ORDERS`, `SERVICE_LINES` |
| FX rates | public API | JSON | Airflow fetch → dlt → `LANDING.FX_RATES` → stream + task `MERGE` | `BRONZE.FX_RATES` |

## Dealer file feeds

Each feed lives in `data/landing/<path>/dt=YYYY-MM-DD/` locally and in the same
folder under `@LANDING.STG_DEALER_FILES`. The formats differ on purpose:

| Source | Format | Header style | Timestamp format | Lines/day |
|---|---|---|---|---:|
| `dealer_jkt01` | CSV | snake_case | `%Y-%m-%d %H:%M:%S` | 40 |
| `dealer_sby01` | XLSX | Title Case (`Invoice No`, `Part Number`) | `%d/%m/%Y %H:%M` | 35 |
| `dealer_bdg01` | JSON (array) | camelCase | ISO 8601 with `+07:00` | 30 |
| `dealer_mdn01` | Parquet | UPPER (`TRX_TS`, `CCY`) | `%Y%m%d%H%M%S` | 25 |
| `dealer_dps01` | CSV | Indonesian (`no_faktur`, `jumlah`), **different column order** | `%d-%m-%Y %H:%M` | 20 |

`field_map` in the config maps each target column to the file's column/key.
The loader builds the `COPY INTO` transformation from it: CSV columns by
position (`$n`, in `field_map` order), JSON/Parquet by key (`$1:"key"`).
Snowflake cannot read XLSX, so XLSX is converted to Parquet (all strings) before
`PUT`. All business columns land in BRONZE as raw `VARCHAR`; typing and cleaning
happen in SILVER (dbt). Each row also gets `_source_name`, `_business_date`,
`_source_file`, `_source_row` and `_loaded_at`.

Adding a dealer = adding one block under `file_sources`.

## Injected data-quality issues

The generator injects problems at configurable rates (`dirty_data`) and writes
every injected issue to `data/labels/dt=<date>/dirty_labels.json`
(`source`, `invoice_no`, `line_no`, `issue`) so SILVER tests can check them.

| Issue | Rate | What it looks like |
|---|---:|---|
| `duplicate` | 2 % | the same sales line delivered twice |
| `null_qty` | 2 % | `qty` empty |
| `dealer_code_case` | 10 % | `jkt01` instead of `JKT01` |
| `timestamp_format` | 3 % | `sold_at` in `%d/%m/%Y %H:%M` instead of the feed's format |

Generated labels for the 5 demo days (seed 20261201, scale 1):

| Day | Total | dealer_code_case | null_qty | duplicate | timestamp_format |
|---|---:|---:|---:|---:|---:|
| 2026-12-01 | 17 | 7 | 4 | 3 | 3 |
| 2026-12-02 | 28 | 17 | 5 | 4 | 2 |
| 2026-12-03 | 25 | 12 | 2 | 4 | 7 |
| 2026-12-04 | 30 | 17 | 3 | 4 | 6 |
| 2026-12-05 | 28 | 15 | 4 | 4 | 5 |

SILVER handled them (checked in Snowflake after day 5): BRONZE held 769 sales
rows, SILVER 750 — exactly the 19 labelled duplicates removed; 18 lines carry
`is_qty_missing` (= the 18 `null_qty` labels); every `sold_at` parsed and falls
on its file's business day (test `assert_sold_at_on_business_date`); every
dealer code matches the dealer master after upper-casing.

## Workshop OLTP database (Postgres)

Database `workshop_oltp`, schema `workshop` ([`oltp/schema.sql`](oltp/schema.sql)):

| Table | Key | Notes |
|---|---|---|
| `customers` | `customer_id` | ~2 % get a contact update per day (`updated_at` moves) |
| `vehicles` | `vehicle_id` | `vin` unique, belongs to a customer |
| `service_work_orders` | `work_order_id` | `status` ∈ OPEN, IN_PROGRESS, DONE, CANCELLED |
| `service_lines` | `line_id` | `LABOR` or `PART`, price in IDR |
| `sim_runs` | `business_date` | which days were already simulated (not extracted) |

`python -m generator.cli --date D` (or the `generate_daily` DAG) simulates one
business day: new customers and vehicles, 8 new work orders per dealer, and
status changes on open ones (OPEN → IN_PROGRESS, extra part lines,
IN_PROGRESS → DONE / CANCELLED). Days must be simulated in order; a day that is
already in `sim_runs` is skipped, so a rerun does not change the database.

dlt extracts every table incrementally on `updated_at` in **append** mode, so
`LANDING.OLTP_*` is a change log (one row per version). The task's `MERGE`
keeps the latest version per key in BRONZE.

## FX rates

- Provider: [Frankfurter](https://frankfurter.dev/) — open-source API, no API
  key, reference rates published by the European Central Bank (ECB).
- Request: `GET https://api.frankfurter.dev/v1/{start}..{end}?base=USD&symbols=IDR`
  (and `base=JPY`), with a 7-day lookback because the ECB publishes on working
  days only.
- The raw response is kept in `data/landing/fx/dt=<date>/` and uploaded to
  `@LANDING.STG_FX` for audit; dlt loads the parsed rows.
- The site states that v1 is deprecated in favour of v2 but "remains available
  indefinitely". Moving to v2 is a possible later change.
- No published rate limit was found on the site. The pipeline makes 2 requests
  per run.
