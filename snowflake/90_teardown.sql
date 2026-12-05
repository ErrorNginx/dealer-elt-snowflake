/* =============================================================================
   90_teardown.sql — Dealer ELT on Snowflake
   -----------------------------------------------------------------------------
   !!!  WARNING — DESTRUCTIVE  !!!
   Drops EVERY object created by this project:
     databases DEALER_PROD (+ DEALER_DEV clone), including all stages, staged
     files, Iceberg (SNOWFLAKE_MANAGED) data, tables and run logs;
     warehouses WH_LOAD, WH_TRANSFORM; resource monitor RM_DEALER_ELT;
     user SVC_AIRFLOW; roles R_PIPELINE_ADMIN, R_LOADER, R_TRANSFORMER, R_ANALYST.

   Does NOT touch COMPUTE_WH or RM_TRIAL.

   Recovery: a dropped database can be restored with UNDROP DATABASE only
   within its Time Travel retention (1 day on Standard Edition).
   Users, roles, warehouses and resource monitors cannot be undropped:
   re-run 00_account_setup.sql and 10_objects.sql.

   Run in Snowsight as ACCOUNTADMIN, deliberately, statement by statement
   or with "Run All" after reading this header.
   ============================================================================= */

USE ROLE ACCOUNTADMIN;

-- Stop anything still running in the project warehouses.
ALTER WAREHOUSE IF EXISTS WH_LOAD      SUSPEND;
ALTER WAREHOUSE IF EXISTS WH_TRANSFORM SUSPEND;

-- Databases (dev clone first)
DROP DATABASE IF EXISTS DEALER_DEV;
DROP DATABASE IF EXISTS DEALER_PROD;

-- Compute + cost guardrail
DROP WAREHOUSE IF EXISTS WH_LOAD;
DROP WAREHOUSE IF EXISTS WH_TRANSFORM;
DROP RESOURCE MONITOR IF EXISTS RM_DEALER_ELT;

-- Identity
DROP USER IF EXISTS SVC_AIRFLOW;
DROP ROLE IF EXISTS R_ANALYST;
DROP ROLE IF EXISTS R_TRANSFORMER;
DROP ROLE IF EXISTS R_LOADER;
DROP ROLE IF EXISTS R_PIPELINE_ADMIN;

-- Check: nothing of this project should be listed.
SHOW DATABASES LIKE 'DEALER_%';
SHOW WAREHOUSES LIKE 'WH_%';
SHOW ROLES LIKE 'R_%';
SHOW USERS LIKE 'SVC_AIRFLOW';
