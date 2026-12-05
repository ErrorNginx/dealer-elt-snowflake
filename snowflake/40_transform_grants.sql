/* =============================================================================
   40_transform_grants.sql — privileges dbt (R_TRANSFORMER) needs in Block 5-6
   Run as R_PIPELINE_ADMIN, the owner of the schemas (DAG snowflake_deploy_objects).
   A schema owner may grant privileges on its own schema; no SECURITYADMIN needed.
   ============================================================================= */
USE ROLE R_PIPELINE_ADMIN;

-- agg_daily_dealer_revenue_idr is a Dynamic Table (dbt materialization dynamic_table).
GRANT CREATE DYNAMIC TABLE ON SCHEMA DEALER_PROD.GOLD TO ROLE R_TRANSFORMER;
