/* =============================================================================
   00_account_setup.sql — Dealer ELT on Snowflake
   -----------------------------------------------------------------------------
   Run by a human in Snowsight, logged in as a user that holds ACCOUNTADMIN.
   Run the whole script ("Run All"). It is idempotent: safe to re-run.

   Each section switches to the *least* powerful system role that can do the job:
     USERADMIN     -> roles, service user
     SYSADMIN      -> warehouses, database
     ACCOUNTADMIN  -> resource monitor (only ACCOUNTADMIN can create/assign them)
     SECURITYADMIN -> privilege + future grants (needs MANAGE GRANTS)
     R_PIPELINE_ADMIN -> schemas (owner of the project database)

   BEFORE RUNNING: replace <PASTE_PUBLIC_KEY_HERE> in section 7 with the
   one-line public key (see secrets/README.md). Do not commit the pasted key.

   Does NOT touch COMPUTE_WH or RM_TRIAL.
   Docs:
     https://docs.snowflake.com/en/sql-reference/sql/create-user
     https://docs.snowflake.com/en/user-guide/key-pair-auth
     https://docs.snowflake.com/en/sql-reference/sql/create-resource-monitor
     https://docs.snowflake.com/en/sql-reference/sql/grant-privilege
   ============================================================================= */


/* -----------------------------------------------------------------------------
   1. Roles + hierarchy
      R_LOADER ─┐
                ├─> R_PIPELINE_ADMIN ─> SYSADMIN
      R_TRANSFORMER ┘
      R_ANALYST ───────────────────────> SYSADMIN
   ----------------------------------------------------------------------------- */
USE ROLE USERADMIN;

CREATE ROLE IF NOT EXISTS R_PIPELINE_ADMIN COMMENT = 'Dealer ELT: owner of project database/schemas and DDL';
CREATE ROLE IF NOT EXISTS R_LOADER         COMMENT = 'Dealer ELT: writes LANDING + BRONZE';
CREATE ROLE IF NOT EXISTS R_TRANSFORMER    COMMENT = 'Dealer ELT: reads BRONZE, writes SILVER/GOLD/EXPORT/META (dbt)';
CREATE ROLE IF NOT EXISTS R_ANALYST        COMMENT = 'Dealer ELT: read-only on GOLD';

GRANT ROLE R_LOADER         TO ROLE R_PIPELINE_ADMIN;
GRANT ROLE R_TRANSFORMER    TO ROLE R_PIPELINE_ADMIN;
GRANT ROLE R_PIPELINE_ADMIN TO ROLE SYSADMIN;
GRANT ROLE R_ANALYST        TO ROLE SYSADMIN;


/* -----------------------------------------------------------------------------
   2. Warehouses (XSMALL, suspend after 60 s idle, created suspended)
      CREATE ... IF NOT EXISTS does not change an existing warehouse, so the
      ALTER statements re-apply the intended settings on every run.
   ----------------------------------------------------------------------------- */
USE ROLE SYSADMIN;

CREATE WAREHOUSE IF NOT EXISTS WH_LOAD
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Dealer ELT: PUT/COPY INTO and dlt loads';
CREATE WAREHOUSE IF NOT EXISTS WH_TRANSFORM
  WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  COMMENT = 'Dealer ELT: dbt transformations, exports, analyst queries';

ALTER WAREHOUSE WH_LOAD      SET WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;
ALTER WAREHOUSE WH_TRANSFORM SET WAREHOUSE_SIZE = 'XSMALL' AUTO_SUSPEND = 60 AUTO_RESUME = TRUE;

GRANT USAGE ON WAREHOUSE WH_LOAD      TO ROLE R_LOADER;
GRANT USAGE ON WAREHOUSE WH_TRANSFORM TO ROLE R_TRANSFORMER;
GRANT USAGE ON WAREHOUSE WH_TRANSFORM TO ROLE R_ANALYST;
GRANT MONITOR ON WAREHOUSE WH_LOAD      TO ROLE R_PIPELINE_ADMIN;
GRANT MONITOR ON WAREHOUSE WH_TRANSFORM TO ROLE R_PIPELINE_ADMIN;


/* -----------------------------------------------------------------------------
   3. Resource monitor (dedicated to this project)
      A warehouse can be assigned to only ONE warehouse-level monitor, and one
      monitor can cover many warehouses. We create RM_DEALER_ELT for both project
      warehouses instead of reusing RM_TRIAL, so that:
        - this project has its own, smaller budget (20 credits / month);
        - RM_TRIAL stays exactly as it is (if it is the account-level monitor it
          still caps the whole account on top of this one).
      Check RM_TRIAL's level with:  SHOW RESOURCE MONITORS;  (column "level")
   ----------------------------------------------------------------------------- */
USE ROLE ACCOUNTADMIN;

CREATE RESOURCE MONITOR IF NOT EXISTS RM_DEALER_ELT
  WITH CREDIT_QUOTA = 20
       FREQUENCY = MONTHLY
       START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 50  PERCENT DO NOTIFY
           ON 75  PERCENT DO NOTIFY
           ON 90  PERCENT DO SUSPEND
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;

-- Re-apply quota + triggers on re-runs.
ALTER RESOURCE MONITOR RM_DEALER_ELT SET CREDIT_QUOTA = 20
  TRIGGERS ON 50  PERCENT DO NOTIFY
           ON 75  PERCENT DO NOTIFY
           ON 90  PERCENT DO SUSPEND
           ON 100 PERCENT DO SUSPEND_IMMEDIATE;

ALTER WAREHOUSE WH_LOAD      SET RESOURCE_MONITOR = RM_DEALER_ELT;
ALTER WAREHOUSE WH_TRANSFORM SET RESOURCE_MONITOR = RM_DEALER_ELT;

GRANT MONITOR ON RESOURCE MONITOR RM_DEALER_ELT TO ROLE R_PIPELINE_ADMIN;


/* -----------------------------------------------------------------------------
   4. Database (owned by R_PIPELINE_ADMIN)
      Standard Edition: Time Travel max 1 day.
   ----------------------------------------------------------------------------- */
USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS DEALER_PROD
  DATA_RETENTION_TIME_IN_DAYS = 1
  COMMENT = 'Dealer ELT portfolio demo (synthetic data)';

GRANT OWNERSHIP ON DATABASE DEALER_PROD TO ROLE R_PIPELINE_ADMIN COPY CURRENT GRANTS;


/* -----------------------------------------------------------------------------
   5. Schemas (created by the owner role)
   ----------------------------------------------------------------------------- */
USE ROLE R_PIPELINE_ADMIN;

CREATE SCHEMA IF NOT EXISTS DEALER_PROD.LANDING COMMENT = 'Internal stages + file formats (raw files)';
CREATE SCHEMA IF NOT EXISTS DEALER_PROD.BRONZE  COMMENT = 'Raw tables (Iceberg, SNOWFLAKE_MANAGED) - Block 4';
CREATE SCHEMA IF NOT EXISTS DEALER_PROD.SILVER  COMMENT = 'Cleansed staging models (dbt)';
CREATE SCHEMA IF NOT EXISTS DEALER_PROD.GOLD    COMMENT = 'Marts: facts, dimensions, aggregates (dbt)';
CREATE SCHEMA IF NOT EXISTS DEALER_PROD.EXPORT  COMMENT = 'Finance CSV export stage';
CREATE SCHEMA IF NOT EXISTS DEALER_PROD.META    COMMENT = 'Pipeline run log, data-quality results';


/* -----------------------------------------------------------------------------
   6. Privileges per schema (current objects + FUTURE grants)

      | Role          | LANDING | BRONZE | SILVER | GOLD | EXPORT | META          |
      |---------------|---------|--------|--------|------|--------|---------------|
      | R_LOADER      | write   | write  |   -    |  -   |   -    | insert (log)* |
      | R_TRANSFORMER |   -     | read   | write  | write| write  | write         |
      | R_ANALYST     |   -     |   -    |   -    | read |   -    |   -           |

      * Extension of the agreed matrix: loaders append their own rows to
        META.PIPELINE_RUNS (run log). No update/delete, no DDL.

      Future grants are defined at SCHEMA level only. Snowflake ignores
      database-level future grants for an object type when schema-level ones
      exist for it, so mixing the two levels would be confusing.
      Iceberg tables, streams, tasks and dynamic tables are granted in later
      blocks, together with the objects that need them.
   ----------------------------------------------------------------------------- */
USE ROLE SECURITYADMIN;

-- Database usage
GRANT USAGE ON DATABASE DEALER_PROD TO ROLE R_LOADER;
GRANT USAGE ON DATABASE DEALER_PROD TO ROLE R_TRANSFORMER;
GRANT USAGE ON DATABASE DEALER_PROD TO ROLE R_ANALYST;

-- ---------- R_LOADER: LANDING (stages, file formats, raw tables) ----------
GRANT USAGE, CREATE TABLE ON SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;
GRANT READ, WRITE ON ALL STAGES     IN SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;
GRANT READ, WRITE ON FUTURE STAGES  IN SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;
GRANT USAGE ON ALL FILE FORMATS     IN SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;
GRANT USAGE ON FUTURE FILE FORMATS  IN SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES    IN SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON FUTURE TABLES IN SCHEMA DEALER_PROD.LANDING TO ROLE R_LOADER;

-- ---------- R_LOADER: BRONZE (write) ----------
GRANT USAGE, CREATE TABLE ON SCHEMA DEALER_PROD.BRONZE TO ROLE R_LOADER;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES    IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_LOADER;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON FUTURE TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_LOADER;

-- ---------- R_LOADER: META (append to run log only) ----------
GRANT USAGE ON SCHEMA DEALER_PROD.META TO ROLE R_LOADER;
GRANT SELECT, INSERT ON ALL TABLES    IN SCHEMA DEALER_PROD.META TO ROLE R_LOADER;
GRANT SELECT, INSERT ON FUTURE TABLES IN SCHEMA DEALER_PROD.META TO ROLE R_LOADER;

-- ---------- R_TRANSFORMER: BRONZE (read) ----------
GRANT USAGE ON SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;
GRANT SELECT ON ALL TABLES    IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;
GRANT SELECT ON FUTURE TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;
GRANT SELECT ON ALL VIEWS     IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;
GRANT SELECT ON FUTURE VIEWS  IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;

-- ---------- R_TRANSFORMER: SILVER / GOLD / META (dbt creates + owns its models) ----------
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA DEALER_PROD.SILVER TO ROLE R_TRANSFORMER;
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA DEALER_PROD.GOLD   TO ROLE R_TRANSFORMER;
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA DEALER_PROD.META   TO ROLE R_TRANSFORMER;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES    IN SCHEMA DEALER_PROD.META TO ROLE R_TRANSFORMER;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON FUTURE TABLES IN SCHEMA DEALER_PROD.META TO ROLE R_TRANSFORMER;

-- ---------- R_TRANSFORMER: EXPORT (unload to stage, GET files) ----------
GRANT USAGE, CREATE TABLE, CREATE VIEW ON SCHEMA DEALER_PROD.EXPORT TO ROLE R_TRANSFORMER;
GRANT READ, WRITE ON ALL STAGES    IN SCHEMA DEALER_PROD.EXPORT TO ROLE R_TRANSFORMER;
GRANT READ, WRITE ON FUTURE STAGES IN SCHEMA DEALER_PROD.EXPORT TO ROLE R_TRANSFORMER;
GRANT USAGE ON ALL FILE FORMATS    IN SCHEMA DEALER_PROD.EXPORT TO ROLE R_TRANSFORMER;
GRANT USAGE ON FUTURE FILE FORMATS IN SCHEMA DEALER_PROD.EXPORT TO ROLE R_TRANSFORMER;

-- ---------- R_ANALYST: GOLD (read only) ----------
GRANT USAGE ON SCHEMA DEALER_PROD.GOLD TO ROLE R_ANALYST;
GRANT SELECT ON ALL TABLES    IN SCHEMA DEALER_PROD.GOLD TO ROLE R_ANALYST;
GRANT SELECT ON FUTURE TABLES IN SCHEMA DEALER_PROD.GOLD TO ROLE R_ANALYST;
GRANT SELECT ON ALL VIEWS     IN SCHEMA DEALER_PROD.GOLD TO ROLE R_ANALYST;
GRANT SELECT ON FUTURE VIEWS  IN SCHEMA DEALER_PROD.GOLD TO ROLE R_ANALYST;

-- ---------- 6b. Block 4: Iceberg tables in BRONZE + task execution ----------
-- (same as 01_task_grants.sql; kept here so a fresh setup is one script)
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON FUTURE ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_LOADER;
GRANT SELECT ON FUTURE ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;
-- Tasks run with their owner's privileges; the owner needs EXECUTE TASK.
GRANT EXECUTE TASK ON ACCOUNT TO ROLE R_PIPELINE_ADMIN;

-- ---------- 6c. Block 6: DEV clone, analyst warehouse ----------
-- (same as 02_delivery_grants.sql items 1-2)
GRANT CREATE DATABASE ON ACCOUNT TO ROLE R_PIPELINE_ADMIN;
GRANT USAGE ON WAREHOUSE WH_TRANSFORM TO ROLE R_ANALYST;


/* -----------------------------------------------------------------------------
   7. Service user SVC_AIRFLOW (key-pair only, no password)
      TYPE = SERVICE: non-human user; cannot log in with a password or use MFA.
      DEFAULT_SECONDARY_ROLES = () : a session only has the role it asks for, so
      a "loader" connection cannot silently use transformer privileges.
      The public key is set with ALTER (not inside CREATE) so this script has
      ONE paste location and a re-run also updates the key.
   ----------------------------------------------------------------------------- */
USE ROLE USERADMIN;

CREATE USER IF NOT EXISTS SVC_AIRFLOW
  TYPE = SERVICE
  COMMENT = 'Dealer ELT: Airflow / dbt / dlt service user (key-pair auth)';

ALTER USER SVC_AIRFLOW SET
  TYPE = SERVICE
  DEFAULT_ROLE = R_TRANSFORMER
  DEFAULT_WAREHOUSE = WH_TRANSFORM
  DEFAULT_NAMESPACE = DEALER_PROD.META
  DEFAULT_SECONDARY_ROLES = ()
  RSA_PUBLIC_KEY = '<PASTE_PUBLIC_KEY_HERE>';

GRANT ROLE R_LOADER      TO USER SVC_AIRFLOW;
GRANT ROLE R_TRANSFORMER TO USER SVC_AIRFLOW;

-- 7b. OPTIONAL — lets Airflow deploy project DDL (snowflake/10_objects.sql and later
--     scripts) through the `snowflake_admin` connection (DAG snowflake_deploy_objects).
--     Trade-off: whoever holds the private key can then create/drop objects in
--     DEALER_PROD (not in the rest of the account).
--     If you skip this line, run 10_objects.sql yourself in Snowsight
--     with USE ROLE R_PIPELINE_ADMIN.
GRANT ROLE R_PIPELINE_ADMIN TO USER SVC_AIRFLOW;


/* -----------------------------------------------------------------------------
   8. Verification (read the results in Snowsight)
   ----------------------------------------------------------------------------- */
USE ROLE ACCOUNTADMIN;

SHOW ROLES LIKE 'R_%';
SHOW GRANTS TO ROLE R_PIPELINE_ADMIN;
SHOW GRANTS TO ROLE R_LOADER;
SHOW GRANTS TO ROLE R_TRANSFORMER;
SHOW GRANTS TO ROLE R_ANALYST;
SHOW FUTURE GRANTS IN SCHEMA DEALER_PROD.LANDING;
SHOW FUTURE GRANTS IN SCHEMA DEALER_PROD.GOLD;
SHOW GRANTS TO USER SVC_AIRFLOW;

-- Expect: both warehouses state=SUSPENDED, resource_monitor=RM_DEALER_ELT
SHOW WAREHOUSES LIKE 'WH_%';
SHOW RESOURCE MONITORS;

-- Expect: TYPE = SERVICE, HAS_RSA_PUBLIC_KEY = true, RSA_PUBLIC_KEY_FP = SHA256:...
DESC USER SVC_AIRFLOW;
-- Fingerprint only (compare with the openssl command in secrets/README.md):
SELECT SUBSTR((SELECT "value" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
               WHERE "property" = 'RSA_PUBLIC_KEY_FP'), LEN('SHA256:') + 1) AS rsa_public_key_fp;
