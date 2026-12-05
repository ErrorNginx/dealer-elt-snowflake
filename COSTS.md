# Costs

> Numbers in this file are only filled in from **real** query results against
> `SNOWFLAKE.ACCOUNT_USAGE`. No estimates are presented as measurements.

## Guardrails in place

| Guardrail | Setting | Where |
|---|---|---|
| Warehouse size | `XSMALL` for `WH_LOAD` and `WH_TRANSFORM` | `snowflake/00_account_setup.sql` §2 |
| Auto-suspend | 60 s idle, `AUTO_RESUME = TRUE`, created suspended | §2 |
| Project resource monitor | `RM_DEALER_ELT`: 20 credits / month. Notify at 50 % and 75 %, suspend at 90 %, suspend immediately at 100 % | §3 |
| Account / trial monitor | `RM_TRIAL` (60 credits), created before this project, untouched | — |
| Query attribution | `QUERY_TAG` = `dealer-elt:airflow:{loader,transformer,admin}`, `dealer-elt:dbt:{prod,dev}` | Airflow connections, `dbt/profiles.yml` |

Resource monitors only cover **warehouses**. Serverless features used later
(Dynamic Tables, Iceberg storage) are not stopped by them and must be
watched separately. The Block 4 task is warehouse-based (`WH_LOAD`), so its
compute *is* covered by `RM_DEALER_ELT` ([resource monitors docs](https://docs.snowflake.com/en/user-guide/resource-monitors)).

## Data latency

`SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY` lags by **up to 3 hours**,
and the `CREDITS_USED_CLOUD_SERVICES` / `CREDITS_ATTRIBUTED_COMPUTE_QUERIES`
columns by **up to 6 hours**
([view docs](https://docs.snowflake.com/en/sql-reference/account-usage/warehouse_metering_history)).
Run the queries below the next day for a complete picture.
`CREDITS_USED` does not include the cloud-services adjustment, so it can be
higher than what is actually billed.

## Queries

Run in Snowsight as `ACCOUNTADMIN` (it can read `SNOWFLAKE.ACCOUNT_USAGE` by default).

### Credits per project warehouse per day

```sql
SELECT
    warehouse_name,
    DATE_TRUNC('day', start_time)          AS usage_day,
    SUM(credits_used_compute)              AS credits_compute,
    SUM(credits_used_cloud_services)       AS credits_cloud_services,
    SUM(credits_used)                      AS credits_total
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name IN ('WH_LOAD', 'WH_TRANSFORM')
  AND start_time >= '2026-12-05'::TIMESTAMP_LTZ
GROUP BY 1, 2
ORDER BY 2, 1;
```

### Project total so far

```sql
SELECT
    warehouse_name,
    SUM(credits_used) AS credits_total
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name IN ('WH_LOAD', 'WH_TRANSFORM')
  AND start_time >= '2026-12-05'::TIMESTAMP_LTZ
GROUP BY ROLLUP (warehouse_name)
ORDER BY warehouse_name NULLS LAST;
```

### Resource monitor status (real time, no latency)

```sql
SHOW RESOURCE MONITORS LIKE 'RM_%';
-- columns credit_quota, used_credits, remaining_credits
```

## Measured usage

### Resource monitor snapshots (`SHOW RESOURCE MONITORS`, real time)

| Measured at | Monitor | Used credits | Quota | What ran |
|---|---|---:|---:|---|
| 2026-12-05 ~11:21 WIB | RM_DEALER_ELT | 0.07 | 20 | Block 2: `10_objects.sql` deploy (metadata only), `dbt debug`, one `snowflake_healthcheck` run, verification queries |
| 2026-12-05 ~12:15 WIB | RM_DEALER_ELT | 0.54 | 20 | Blocks 3–4: Iceberg feature probes, `20_bronze.sql` deploy, 3 business days ingested + reruns of days 1 and 3 (COPY, dlt loads, `MERGE` task), verification queries |

### Per warehouse (ACCOUNT_USAGE, filled the next day)

| Period | WH_LOAD | WH_TRANSFORM | Total credits | Measured on | Notes |
|---|---:|---:|---:|---|---|
| _to be filled from the queries above_ | | | | | |
