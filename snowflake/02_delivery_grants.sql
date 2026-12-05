/* =============================================================================
   02_delivery_grants.sql — Block 6 account-level grants (run by a human)
   -----------------------------------------------------------------------------
   Run in Snowsight as ACCOUNTADMIN with "Run All" (Ctrl/Cmd+Shift+Enter);
   a plain Run executes only the statement under the cursor.
   Items 1-2 are also in 00_account_setup.sql §6c, so a fresh setup is one script.

   1. CREATE DATABASE for R_PIPELINE_ADMIN -> it can create DEALER_DEV as a
      zero-copy clone of DEALER_PROD (DAG snowflake_dev_clone). It owns only
      what it creates; it gets no access to other databases.
   2. R_ANALYST can use WH_TRANSFORM (a role needs a warehouse to query; the
      warehouse stays under resource monitor RM_DEALER_ELT).
   3. R_ANALYST granted to SVC_AIRFLOW -> the DAG governance_proof can query
      GOLD.V_CUSTOMER_SAFE as R_ANALYST and record the masked result.
      Trade-off: the service user gains read-only access to GOLD. Skip this line
      and run the proof queries at the bottom yourself if you prefer.
   4. OPTIONAL — SNOWFLAKE.USAGE_VIEWER for R_PIPELINE_ADMIN -> `make costs`
      can read WAREHOUSE_METERING_HISTORY etc. from ACCOUNT_USAGE (read-only
      usage/cost views; no access to data or query text of other users).
   ============================================================================= */
USE ROLE ACCOUNTADMIN;

GRANT CREATE DATABASE ON ACCOUNT TO ROLE R_PIPELINE_ADMIN;            -- 1
GRANT USAGE ON WAREHOUSE WH_TRANSFORM TO ROLE R_ANALYST;              -- 2
GRANT ROLE R_ANALYST TO USER SVC_AIRFLOW;                             -- 3
GRANT DATABASE ROLE SNOWFLAKE.USAGE_VIEWER TO ROLE R_PIPELINE_ADMIN;  -- 4 (optional)

-- Check
SHOW GRANTS TO ROLE R_PIPELINE_ADMIN;
SHOW GRANTS TO USER SVC_AIRFLOW;

-- Manual proof (alternative to item 3): same query, two roles.
-- USE ROLE R_TRANSFORMER; USE WAREHOUSE WH_TRANSFORM;
-- SELECT customer_id, full_name, phone, email FROM DEALER_PROD.GOLD.V_CUSTOMER_SAFE ORDER BY 1 LIMIT 3;
-- USE ROLE R_ANALYST;
-- SELECT customer_id, full_name, phone, email FROM DEALER_PROD.GOLD.V_CUSTOMER_SAFE ORDER BY 1 LIMIT 3;
