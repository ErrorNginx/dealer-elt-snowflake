/* =============================================================================
   01_task_grants.sql — account-level grants needed from Block 4 on
   -----------------------------------------------------------------------------
   Run by a human in Snowsight (needs MANAGE GRANTS: SECURITYADMIN or ACCOUNTADMIN).
   Idempotent. Also included in 00_account_setup.sql (section 6b) for fresh setups.

   Why:
   - Snowflake Tasks run with the privileges of their OWNER role, and that role
     needs the global EXECUTE TASK privilege ("Required to run any tasks the role
     owns"). The MERGE task is owned by R_PIPELINE_ADMIN.
     https://docs.snowflake.com/en/user-guide/tasks-intro
   - Future grants on Iceberg tables in BRONZE (schema-level future grants need
     MANAGE GRANTS; the owner role can only grant on existing objects).
   ============================================================================= */

USE ROLE SECURITYADMIN;

GRANT EXECUTE TASK ON ACCOUNT TO ROLE R_PIPELINE_ADMIN;

GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON FUTURE ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_LOADER;
GRANT SELECT ON FUTURE ICEBERG TABLES IN SCHEMA DEALER_PROD.BRONZE TO ROLE R_TRANSFORMER;

-- Check
SHOW GRANTS TO ROLE R_PIPELINE_ADMIN;
SHOW FUTURE GRANTS IN SCHEMA DEALER_PROD.BRONZE;
