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
| `COPY INTO <table>` with transformation `SELECT` | Dealer files → BRONZE (`ingestion/file_loader.py`): CSV by `$position`, JSON/Parquet by `$1:"key"`, plus `METADATA$FILENAME` / `METADATA$FILE_ROW_NUMBER` | ✅ | Verified on this account: COPY into an Iceberg table works, and load metadata also applies there (a 2nd COPY without `FORCE` loads 0 files). Reruns use `DELETE` + `COPY ... FORCE = TRUE` in one transaction |
| `COPY INTO @stage` | Finance CSV export | 🔜 Block 6 | |
| Iceberg tables (`CATALOG = 'SNOWFLAKE'`, `EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'`) | All 8 `BRONZE` tables (`20_bronze.sql`) | ✅ | Verified as `R_PIPELINE_ADMIN`: CREATE, INSERT, MERGE, DELETE, COPY, `GRANT ... ON ALL ICEBERG TABLES` |
| Streams (append-only, `SHOW_INITIAL_ROWS = TRUE`) | `LANDING.STRM_*` on the 5 dlt landing tables (`30_streams_tasks.sql`) | ✅ | Placed on native LANDING tables: the docs do not list streams on Snowflake-managed Iceberg tables as supported, so this is not relied on |
| Tasks + stored procedure (`EXECUTE AS OWNER`) | `BRONZE.TSK_MERGE_LANDING_TO_BRONZE` → `SP_MERGE_LANDING_TO_BRONZE` (5 `MERGE`s, latest row per key) | ✅ | Warehouse task on `WH_LOAD`, guarded by `SYSTEM$STREAM_HAS_DATA`. Left **suspended**; Airflow runs it with `EXECUTE TASK ... AWAIT`. Owner needs account-level `EXECUTE TASK` (`01_task_grants.sql`, SECURITYADMIN) |
| Dynamic Tables | One GOLD aggregate | 🔜 Block 6 | Loose `TARGET_LAG` to save credits |
| Secure views | `GOLD.V_CUSTOMER_SAFE` (PII hidden via `CURRENT_ROLE()`) | 🔜 Block 6 | Replaces masking policies, which are ❌ on Standard |
| Zero-copy clone | `DEALER_DEV` from `DEALER_PROD` | 🔜 Block 6 | |
| Time Travel | Recovery demo | 🔜 Block 6 | ❌ beyond 1 day on Standard (`DATA_RETENTION_TIME_IN_DAYS = 1`) |
| Masking / row access policies | — | ❌ | Enterprise+ ("Unsupported feature" on this account) |
| Materialized views | — | ❌ | Enterprise+ |
| Data Metric Functions | — | ❌ | Enterprise+; replaced by dbt tests + `META.DQ_RESULTS` |
| External network access | — | ❌ | Not on trial; Airflow fetches the FX API instead |
