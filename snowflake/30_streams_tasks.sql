/* =============================================================================
   30_streams_tasks.sql — LANDING (append-only change log) -> BRONZE (Iceberg)
   -----------------------------------------------------------------------------
   Run as R_PIPELINE_ADMIN. Executed by the DAG ingest_sources after the first
   dlt load (the LANDING tables are created by dlt, so streams can only be
   created once they exist). Idempotent:
     - CREATE STREAM IF NOT EXISTS  (never resets a stream's offset)
     - CREATE OR REPLACE PROCEDURE  (stateless)
     - CREATE OR ALTER TASK         (keeps the task's state)

   Streams: APPEND_ONLY (LANDING tables only receive inserts from dlt) and
   SHOW_INITIAL_ROWS = TRUE, so rows loaded *before* the stream existed are
   returned on first consumption instead of being skipped.

   The task runs on WH_LOAD (covered by resource monitor RM_DEALER_ELT). It is
   left SUSPENDED: Airflow triggers it with EXECUTE TASK ... AWAIT right after
   loading. Resume it (ALTER TASK ... RESUME) to let Snowflake also run it on its
   schedule; the WHEN condition is evaluated in cloud services, so a run with no
   new data does not start the warehouse.
   Needs: GRANT EXECUTE TASK ON ACCOUNT TO ROLE R_PIPELINE_ADMIN (01_task_grants.sql).
   ============================================================================= */

USE ROLE R_PIPELINE_ADMIN;
USE DATABASE DEALER_PROD;

-- ---------------------------------------------------------------------------
-- Streams on the dlt landing tables
-- ---------------------------------------------------------------------------
CREATE STREAM IF NOT EXISTS LANDING.STRM_OLTP_CUSTOMERS
  ON TABLE LANDING.OLTP_CUSTOMERS APPEND_ONLY = TRUE SHOW_INITIAL_ROWS = TRUE;
CREATE STREAM IF NOT EXISTS LANDING.STRM_OLTP_VEHICLES
  ON TABLE LANDING.OLTP_VEHICLES APPEND_ONLY = TRUE SHOW_INITIAL_ROWS = TRUE;
CREATE STREAM IF NOT EXISTS LANDING.STRM_OLTP_SERVICE_WORK_ORDERS
  ON TABLE LANDING.OLTP_SERVICE_WORK_ORDERS APPEND_ONLY = TRUE SHOW_INITIAL_ROWS = TRUE;
CREATE STREAM IF NOT EXISTS LANDING.STRM_OLTP_SERVICE_LINES
  ON TABLE LANDING.OLTP_SERVICE_LINES APPEND_ONLY = TRUE SHOW_INITIAL_ROWS = TRUE;
CREATE STREAM IF NOT EXISTS LANDING.STRM_FX_RATES
  ON TABLE LANDING.FX_RATES APPEND_ONLY = TRUE SHOW_INITIAL_ROWS = TRUE;

-- ---------------------------------------------------------------------------
-- MERGE procedure: latest version per business key wins (by updated_at)
-- ---------------------------------------------------------------------------
CREATE OR REPLACE PROCEDURE BRONZE.SP_MERGE_LANDING_TO_BRONZE()
  RETURNS VARCHAR
  LANGUAGE SQL
  EXECUTE AS OWNER
AS
$$
DECLARE
  result VARCHAR DEFAULT '';
BEGIN
  MERGE INTO BRONZE.CUSTOMERS t
  USING (
    SELECT customer_id, full_name, phone, email, city, created_at, updated_at, _dlt_load_id
    FROM LANDING.STRM_OLTP_CUSTOMERS
    QUALIFY ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY updated_at DESC, _dlt_load_id DESC) = 1
  ) s
  ON t.customer_id = s.customer_id
  WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
    full_name = s.full_name, phone = s.phone, email = s.email, city = s.city,
    created_at = s.created_at::TIMESTAMP_LTZ(6), updated_at = s.updated_at::TIMESTAMP_LTZ(6),
    _dlt_load_id = s._dlt_load_id, _merged_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (customer_id, full_name, phone, email, city, created_at, updated_at, _dlt_load_id, _merged_at)
  VALUES
    (s.customer_id, s.full_name, s.phone, s.email, s.city, s.created_at::TIMESTAMP_LTZ(6),
     s.updated_at::TIMESTAMP_LTZ(6), s._dlt_load_id, CURRENT_TIMESTAMP());
  result := result || 'CUSTOMERS:' || SQLROWCOUNT || ' ';

  MERGE INTO BRONZE.VEHICLES t
  USING (
    SELECT vehicle_id, vin, customer_id, make, model, model_year, plate_no, created_at, updated_at, _dlt_load_id
    FROM LANDING.STRM_OLTP_VEHICLES
    QUALIFY ROW_NUMBER() OVER (PARTITION BY vehicle_id ORDER BY updated_at DESC, _dlt_load_id DESC) = 1
  ) s
  ON t.vehicle_id = s.vehicle_id
  WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
    vin = s.vin, customer_id = s.customer_id, make = s.make, model = s.model,
    model_year = s.model_year, plate_no = s.plate_no,
    created_at = s.created_at::TIMESTAMP_LTZ(6), updated_at = s.updated_at::TIMESTAMP_LTZ(6),
    _dlt_load_id = s._dlt_load_id, _merged_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (vehicle_id, vin, customer_id, make, model, model_year, plate_no, created_at, updated_at, _dlt_load_id, _merged_at)
  VALUES
    (s.vehicle_id, s.vin, s.customer_id, s.make, s.model, s.model_year, s.plate_no,
     s.created_at::TIMESTAMP_LTZ(6), s.updated_at::TIMESTAMP_LTZ(6), s._dlt_load_id, CURRENT_TIMESTAMP());
  result := result || 'VEHICLES:' || SQLROWCOUNT || ' ';

  MERGE INTO BRONZE.SERVICE_WORK_ORDERS t
  USING (
    SELECT work_order_id, wo_number, dealer_code, vehicle_id, customer_id, status, mileage_km,
           opened_at, closed_at, created_at, updated_at, _dlt_load_id
    FROM LANDING.STRM_OLTP_SERVICE_WORK_ORDERS
    QUALIFY ROW_NUMBER() OVER (PARTITION BY work_order_id ORDER BY updated_at DESC, _dlt_load_id DESC) = 1
  ) s
  ON t.work_order_id = s.work_order_id
  WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
    wo_number = s.wo_number, dealer_code = s.dealer_code, vehicle_id = s.vehicle_id,
    customer_id = s.customer_id, status = s.status, mileage_km = s.mileage_km,
    opened_at = s.opened_at::TIMESTAMP_LTZ(6), closed_at = s.closed_at::TIMESTAMP_LTZ(6),
    created_at = s.created_at::TIMESTAMP_LTZ(6), updated_at = s.updated_at::TIMESTAMP_LTZ(6),
    _dlt_load_id = s._dlt_load_id, _merged_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (work_order_id, wo_number, dealer_code, vehicle_id, customer_id, status, mileage_km,
     opened_at, closed_at, created_at, updated_at, _dlt_load_id, _merged_at)
  VALUES
    (s.work_order_id, s.wo_number, s.dealer_code, s.vehicle_id, s.customer_id, s.status, s.mileage_km,
     s.opened_at::TIMESTAMP_LTZ(6), s.closed_at::TIMESTAMP_LTZ(6), s.created_at::TIMESTAMP_LTZ(6),
     s.updated_at::TIMESTAMP_LTZ(6), s._dlt_load_id, CURRENT_TIMESTAMP());
  result := result || 'SERVICE_WORK_ORDERS:' || SQLROWCOUNT || ' ';

  MERGE INTO BRONZE.SERVICE_LINES t
  USING (
    SELECT line_id, work_order_id, line_type, part_no, description, qty, unit_price_idr,
           created_at, updated_at, _dlt_load_id
    FROM LANDING.STRM_OLTP_SERVICE_LINES
    QUALIFY ROW_NUMBER() OVER (PARTITION BY line_id ORDER BY updated_at DESC, _dlt_load_id DESC) = 1
  ) s
  ON t.line_id = s.line_id
  WHEN MATCHED AND s.updated_at >= t.updated_at THEN UPDATE SET
    work_order_id = s.work_order_id, line_type = s.line_type, part_no = s.part_no,
    description = s.description, qty = s.qty, unit_price_idr = s.unit_price_idr,
    created_at = s.created_at::TIMESTAMP_LTZ(6), updated_at = s.updated_at::TIMESTAMP_LTZ(6),
    _dlt_load_id = s._dlt_load_id, _merged_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (line_id, work_order_id, line_type, part_no, description, qty, unit_price_idr,
     created_at, updated_at, _dlt_load_id, _merged_at)
  VALUES
    (s.line_id, s.work_order_id, s.line_type, s.part_no, s.description, s.qty, s.unit_price_idr,
     s.created_at::TIMESTAMP_LTZ(6), s.updated_at::TIMESTAMP_LTZ(6), s._dlt_load_id, CURRENT_TIMESTAMP());
  result := result || 'SERVICE_LINES:' || SQLROWCOUNT || ' ';

  MERGE INTO BRONZE.FX_RATES t
  USING (
    SELECT rate_date, base_currency, quote_currency, rate, provider, fetched_at, _dlt_load_id
    FROM LANDING.STRM_FX_RATES
    QUALIFY ROW_NUMBER() OVER (PARTITION BY rate_date, base_currency, quote_currency
                               ORDER BY fetched_at DESC, _dlt_load_id DESC) = 1
  ) s
  ON t.rate_date = s.rate_date AND t.base_currency = s.base_currency AND t.quote_currency = s.quote_currency
  WHEN MATCHED THEN UPDATE SET
    rate = s.rate, provider = s.provider, fetched_at = s.fetched_at::TIMESTAMP_LTZ(6),
    _dlt_load_id = s._dlt_load_id, _merged_at = CURRENT_TIMESTAMP()
  WHEN NOT MATCHED THEN INSERT
    (rate_date, base_currency, quote_currency, rate, provider, fetched_at, _dlt_load_id, _merged_at)
  VALUES
    (s.rate_date, s.base_currency, s.quote_currency, s.rate, s.provider,
     s.fetched_at::TIMESTAMP_LTZ(6), s._dlt_load_id, CURRENT_TIMESTAMP());
  result := result || 'FX_RATES:' || SQLROWCOUNT;

  RETURN result;
END;
$$;

-- ---------------------------------------------------------------------------
-- Task (suspended; triggered by Airflow with EXECUTE TASK ... AWAIT)
-- ---------------------------------------------------------------------------
CREATE OR ALTER TASK BRONZE.TSK_MERGE_LANDING_TO_BRONZE
  WAREHOUSE = WH_LOAD
  SCHEDULE = '60 MINUTES'
  COMMENT = 'MERGE latest LANDING changes (dlt) into BRONZE Iceberg tables'
  WHEN SYSTEM$STREAM_HAS_DATA('DEALER_PROD.LANDING.STRM_OLTP_CUSTOMERS')
    OR SYSTEM$STREAM_HAS_DATA('DEALER_PROD.LANDING.STRM_OLTP_VEHICLES')
    OR SYSTEM$STREAM_HAS_DATA('DEALER_PROD.LANDING.STRM_OLTP_SERVICE_WORK_ORDERS')
    OR SYSTEM$STREAM_HAS_DATA('DEALER_PROD.LANDING.STRM_OLTP_SERVICE_LINES')
    OR SYSTEM$STREAM_HAS_DATA('DEALER_PROD.LANDING.STRM_FX_RATES')
AS
  CALL BRONZE.SP_MERGE_LANDING_TO_BRONZE();

-- Airflow runs EXECUTE TASK as R_LOADER; the task still runs with the owner's privileges.
GRANT OPERATE, MONITOR ON TASK BRONZE.TSK_MERGE_LANDING_TO_BRONZE TO ROLE R_LOADER;

SHOW STREAMS IN SCHEMA DEALER_PROD.LANDING;
SHOW TASKS IN SCHEMA DEALER_PROD.BRONZE;
