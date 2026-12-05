/* =============================================================================
   10_objects.sql — Dealer ELT on Snowflake
   -----------------------------------------------------------------------------
   Run as R_PIPELINE_ADMIN (owner of DEALER_PROD), either
     - from Airflow: DAG `snowflake_deploy_objects` (connection snowflake_admin), or
     - in Snowsight: paste and "Run All".
   Idempotent: only CREATE ... IF NOT EXISTS. Nothing is replaced, so files
   already uploaded to the internal stages are never lost.
   To change an existing object, use ALTER (or drop it on purpose).

   Iceberg / BRONZE tables are NOT created here (Block 4).
   No warehouse is needed: these are metadata-only DDL statements.
   ============================================================================= */

USE ROLE R_PIPELINE_ADMIN;
USE DATABASE DEALER_PROD;


/* -----------------------------------------------------------------------------
   1. File formats (LANDING)
   ----------------------------------------------------------------------------- */

-- CSV, columns matched by position; first line is a header and is skipped.
CREATE FILE FORMAT IF NOT EXISTS LANDING.FF_CSV
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_DELIMITER = ','
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  TRIM_SPACE = TRUE
  EMPTY_FIELD_AS_NULL = TRUE
  NULL_IF = ('', 'NULL', 'null', 'N/A', 'n/a')
  ENCODING = 'UTF8'
  COMMENT = 'Dealer CSV files, positional columns, header skipped';

-- CSV, columns matched by header name (COPY ... MATCH_BY_COLUMN_NAME, INFER_SCHEMA).
-- Dealers send the same data with different column order.
CREATE FILE FORMAT IF NOT EXISTS LANDING.FF_CSV_HEADER
  TYPE = CSV
  PARSE_HEADER = TRUE
  FIELD_DELIMITER = ','
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  TRIM_SPACE = TRUE
  EMPTY_FIELD_AS_NULL = TRUE
  NULL_IF = ('', 'NULL', 'null', 'N/A', 'n/a')
  ENCODING = 'UTF8'
  COMMENT = 'Dealer CSV files, columns matched by header name';

CREATE FILE FORMAT IF NOT EXISTS LANDING.FF_JSON
  TYPE = JSON
  STRIP_OUTER_ARRAY = TRUE
  COMMENT = 'Dealer JSON files and FX API payloads';

CREATE FILE FORMAT IF NOT EXISTS LANDING.FF_PARQUET
  TYPE = PARQUET
  COMMENT = 'Dealer Parquet files (and XLSX converted to Parquet in Airflow)';


/* -----------------------------------------------------------------------------
   2. Internal stages
   ----------------------------------------------------------------------------- */

CREATE STAGE IF NOT EXISTS LANDING.STG_DEALER_FILES
  COMMENT = 'Daily dealer files (CSV / JSON / Parquet), path: <dealer>/<yyyy-mm-dd>/';

CREATE STAGE IF NOT EXISTS LANDING.STG_FX
  FILE_FORMAT = (FORMAT_NAME = 'DEALER_PROD.LANDING.FF_JSON')
  COMMENT = 'FX rate API responses (JSON)';


/* -----------------------------------------------------------------------------
   3. Export (finance CSV feed)
   ----------------------------------------------------------------------------- */

CREATE FILE FORMAT IF NOT EXISTS EXPORT.FF_CSV_EXPORT
  TYPE = CSV
  FIELD_DELIMITER = ','
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  NULL_IF = ('')
  COMPRESSION = NONE
  COMMENT = 'Uncompressed CSV for finance (header added by COPY INTO ... HEADER = TRUE)';

CREATE STAGE IF NOT EXISTS EXPORT.STG_FINANCE
  FILE_FORMAT = (FORMAT_NAME = 'DEALER_PROD.EXPORT.FF_CSV_EXPORT')
  COMMENT = 'Daily finance CSV + manifest, path: finance/dt=<yyyy-mm-dd>/';


/* -----------------------------------------------------------------------------
   4. Pipeline run log
   ----------------------------------------------------------------------------- */

CREATE TABLE IF NOT EXISTS META.PIPELINE_RUNS (
  run_id       VARCHAR        NOT NULL COMMENT 'Airflow dag_run run_id',
  dag_id       VARCHAR        NOT NULL,
  task_id      VARCHAR        NOT NULL,
  source       VARCHAR                 COMMENT 'Source name from config/sources.yaml',
  rows_loaded  NUMBER(38, 0),
  started_at   TIMESTAMP_TZ,
  finished_at  TIMESTAMP_TZ,
  status       VARCHAR        NOT NULL COMMENT 'success | failed | skipped',
  inserted_at  TIMESTAMP_TZ   DEFAULT CURRENT_TIMESTAMP()
)
COMMENT = 'One row per pipeline task run (written by Airflow)';


/* -----------------------------------------------------------------------------
   5. Check
   ----------------------------------------------------------------------------- */
SHOW FILE FORMATS IN DATABASE DEALER_PROD;
SHOW STAGES IN DATABASE DEALER_PROD;
SHOW TABLES IN SCHEMA DEALER_PROD.META;
