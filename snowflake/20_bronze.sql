/* =============================================================================
   20_bronze.sql — BRONZE layer: Apache Iceberg tables in Snowflake storage
   -----------------------------------------------------------------------------
   Run as R_PIPELINE_ADMIN (DAG snowflake_deploy_objects, or Snowsight).
   Idempotent: CREATE ... IF NOT EXISTS only.

   CATALOG = 'SNOWFLAKE' + EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED': Snowflake-managed
   Iceberg tables whose Parquet data + Iceberg metadata live in Snowflake storage
   (no S3 bucket / external volume to configure).
   Docs: https://docs.snowflake.com/en/user-guide/tables-iceberg-internal-storage
   Iceberg type rules: timestamps with microsecond precision -> TIMESTAMP_LTZ(6).

   Two kinds of tables:
     a) file feeds  -> loaded by COPY INTO (ingestion/file_loader.py), raw VARCHAR
     b) OLTP + FX   -> current state, MERGEd by task BRONZE.TSK_MERGE_LANDING_TO_BRONZE
                       from append-only LANDING tables (30_streams_tasks.sql)
   ============================================================================= */

USE ROLE R_PIPELINE_ADMIN;
USE DATABASE DEALER_PROD;
USE SCHEMA BRONZE;

-- ---------------------------------------------------------------------------
-- a) File feeds (raw, one row per file row; metadata columns for lineage)
-- ---------------------------------------------------------------------------
CREATE ICEBERG TABLE IF NOT EXISTS DEALER_PARTS_SALES (
  invoice_no      VARCHAR,
  line_no         VARCHAR,
  sold_at         VARCHAR  COMMENT 'Raw timestamp text; formats differ per dealer',
  dealer_code     VARCHAR,
  part_no         VARCHAR,
  qty             VARCHAR,
  unit_price      VARCHAR,
  currency        VARCHAR,
  customer_ref    VARCHAR,
  payment_method  VARCHAR,
  _source_name    VARCHAR  COMMENT 'file_sources[].name in config/sources.yaml',
  _business_date  DATE,
  _source_file    VARCHAR  COMMENT 'METADATA$FILENAME',
  _source_row     NUMBER(38, 0) COMMENT 'METADATA$FILE_ROW_NUMBER',
  _loaded_at      TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Daily dealer parts-sales files (csv/xlsx/json/parquet), raw';

CREATE ICEBERG TABLE IF NOT EXISTS PARTS_CATALOG (
  part_no         VARCHAR,
  part_name       VARCHAR,
  category        VARCHAR,
  currency        VARCHAR,
  unit_price      VARCHAR,
  effective_date  VARCHAR,
  _source_name    VARCHAR,
  _business_date  DATE,
  _source_file    VARCHAR,
  _source_row     NUMBER(38, 0),
  _loaded_at      TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Daily HQ parts catalog snapshot (prices in JPY/USD), raw';

CREATE ICEBERG TABLE IF NOT EXISTS DEALERS (
  dealer_code     VARCHAR,
  dealer_name     VARCHAR,
  city            VARCHAR,
  province        VARCHAR,
  opened_on       VARCHAR,
  _source_name    VARCHAR,
  _business_date  DATE,
  _source_file    VARCHAR,
  _source_row     NUMBER(38, 0),
  _loaded_at      TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Daily HQ dealer master snapshot, raw';

-- ---------------------------------------------------------------------------
-- b) Current state of the workshop OLTP tables + FX rates (typed)
-- ---------------------------------------------------------------------------
CREATE ICEBERG TABLE IF NOT EXISTS CUSTOMERS (
  customer_id   NUMBER(38, 0),
  full_name     VARCHAR  COMMENT 'PII',
  phone         VARCHAR  COMMENT 'PII',
  email         VARCHAR  COMMENT 'PII',
  city          VARCHAR,
  created_at    TIMESTAMP_LTZ(6),
  updated_at    TIMESTAMP_LTZ(6),
  _dlt_load_id  VARCHAR,
  _merged_at    TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Workshop customers, latest version per customer_id';

CREATE ICEBERG TABLE IF NOT EXISTS VEHICLES (
  vehicle_id    NUMBER(38, 0),
  vin           VARCHAR,
  customer_id   NUMBER(38, 0),
  make          VARCHAR,
  model         VARCHAR,
  model_year    NUMBER(38, 0),
  plate_no      VARCHAR,
  created_at    TIMESTAMP_LTZ(6),
  updated_at    TIMESTAMP_LTZ(6),
  _dlt_load_id  VARCHAR,
  _merged_at    TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Workshop vehicles, latest version per vehicle_id';

CREATE ICEBERG TABLE IF NOT EXISTS SERVICE_WORK_ORDERS (
  work_order_id NUMBER(38, 0),
  wo_number     VARCHAR,
  dealer_code   VARCHAR,
  vehicle_id    NUMBER(38, 0),
  customer_id   NUMBER(38, 0),
  status        VARCHAR,
  mileage_km    NUMBER(38, 0),
  opened_at     TIMESTAMP_LTZ(6),
  closed_at     TIMESTAMP_LTZ(6),
  created_at    TIMESTAMP_LTZ(6),
  updated_at    TIMESTAMP_LTZ(6),
  _dlt_load_id  VARCHAR,
  _merged_at    TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Workshop work orders, latest status per work_order_id';

CREATE ICEBERG TABLE IF NOT EXISTS SERVICE_LINES (
  line_id        NUMBER(38, 0),
  work_order_id  NUMBER(38, 0),
  line_type      VARCHAR,
  part_no        VARCHAR,
  description    VARCHAR,
  qty            NUMBER(10, 2),
  unit_price_idr NUMBER(14, 2),
  created_at     TIMESTAMP_LTZ(6),
  updated_at     TIMESTAMP_LTZ(6),
  _dlt_load_id   VARCHAR,
  _merged_at     TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'Workshop work-order lines (labor/part), latest version per line_id';

CREATE ICEBERG TABLE IF NOT EXISTS FX_RATES (
  rate_date      DATE,
  base_currency  VARCHAR,
  quote_currency VARCHAR,
  rate           NUMBER(20, 6),
  provider       VARCHAR,
  fetched_at     TIMESTAMP_LTZ(6),
  _dlt_load_id   VARCHAR,
  _merged_at     TIMESTAMP_LTZ(6)
)
CATALOG = 'SNOWFLAKE' EXTERNAL_VOLUME = 'SNOWFLAKE_MANAGED'
COMMENT = 'ECB reference rates (via Frankfurter): 1 base_currency = rate quote_currency';

-- ---------------------------------------------------------------------------
-- Grants (granted by the owner role; future grants for Iceberg tables are in
-- 01_task_grants.sql because they need MANAGE GRANTS)
-- ---------------------------------------------------------------------------
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_LOADER;
GRANT SELECT ON ALL ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;

SHOW ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE;
