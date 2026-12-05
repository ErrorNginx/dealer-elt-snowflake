# Snowflake features used

Account: trial, **Standard Edition**, AWS `AWS_AP_SOUTHEAST_3` (Jakarta).
Status column: ✅ in use · 🔜 planned (later block) · ❌ not available on this edition/trial.

| Feature | Used where | Status | Standard Edition / trial notes |
|---|---|---|---|
| RBAC: custom role hierarchy | `R_PIPELINE_ADMIN` > `R_LOADER`, `R_TRANSFORMER`; `R_ANALYST`; all under `SYSADMIN` (`00_account_setup.sql` §1) | ✅ | Available on all editions |
| Future grants (schema level) | Per-schema privilege matrix (§6) | ✅ | Schema-level future grants take precedence over database-level ones |
| Service user (`TYPE = SERVICE`) + key-pair auth | `SVC_AIRFLOW`, private key mounted read-only into Airflow (§7) | ✅ | No password, no MFA prompts. `DEFAULT_SECONDARY_ROLES = ()` keeps each connection on one role |
| Virtual warehouses (XS, auto-suspend 60 s) | `WH_LOAD`, `WH_TRANSFORM` (§2) | ✅ | Multi-cluster warehouses need Enterprise (not used) |
| Resource monitor | `RM_DEALER_ELT` on both project warehouses (§3) | ✅ | Covers warehouses only, not serverless features |
| Query tags | Airflow connections + dbt profiles | ✅ | Used to attribute queries in `QUERY_HISTORY` |
| Internal stages + file formats (CSV, JSON, Parquet) | `LANDING.STG_DEALER_FILES`, `LANDING.STG_FX`, `EXPORT.STG_FINANCE` (`10_objects.sql`) | ✅ | Snowflake cannot read XLSX directly, so XLSX is converted in Airflow |
| `COPY INTO <table>` / `COPY INTO @stage` | Landing loads / finance CSV export | 🔜 Block 4 / 6 | |
| Iceberg tables (`SNOWFLAKE_MANAGED` storage) | `BRONZE` layer | 🔜 Block 4 | Create/insert/select already tested on this account |
| Streams & Tasks | Incremental `MERGE` from BRONZE | 🔜 Block 4 | Tasks are serverless or warehouse-based; monitor credits separately |
| Dynamic Tables | One GOLD aggregate | 🔜 Block 6 | Loose `TARGET_LAG` to save credits |
| Secure views | `GOLD.V_CUSTOMER_SAFE` (PII hidden via `CURRENT_ROLE()`) | 🔜 Block 6 | Replaces masking policies, which are ❌ on Standard |
| Zero-copy clone | `DEALER_DEV` from `DEALER_PROD` | 🔜 Block 6 | |
| Time Travel | Recovery demo | 🔜 Block 6 | ❌ beyond 1 day on Standard (`DATA_RETENTION_TIME_IN_DAYS = 1`) |
| Masking / row access policies | — | ❌ | Enterprise+ ("Unsupported feature" on this account) |
| Materialized views | — | ❌ | Enterprise+ |
| Data Metric Functions | — | ❌ | Enterprise+; replaced by dbt tests + `META.DQ_RESULTS` |
| External network access | — | ❌ | Not on trial; Airflow fetches the FX API instead |
