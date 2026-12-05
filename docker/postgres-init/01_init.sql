-- Runs once, on first start of an empty Postgres data volume
-- (official postgres image: /docker-entrypoint-initdb.d/*.sql via psql).
--
-- Creates two databases on the single Postgres container:
--   1. Airflow metadata DB            (user/db from POSTGRES_AIRFLOW_*)
--   2. workshop_oltp (source system)  (user/db from OLTP_DB_*)
--
-- Passwords are read from environment variables with psql's \getenv
-- (psql >= 15), so no secret is hard-coded in this file.

\set ON_ERROR_STOP on

\getenv af_db    POSTGRES_AIRFLOW_DB
\getenv af_user  POSTGRES_AIRFLOW_USER
\getenv af_pass  POSTGRES_AIRFLOW_PASSWORD
\getenv oltp_db   OLTP_DB_NAME
\getenv oltp_user OLTP_DB_USER
\getenv oltp_pass OLTP_DB_PASSWORD

-- ---------------------------------------------------------------------------
-- Airflow metadata database
-- ---------------------------------------------------------------------------
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'af_user', :'af_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'af_user')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'af_db', :'af_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'af_db')
\gexec

-- ---------------------------------------------------------------------------
-- Workshop OLTP database (pipeline *source*, not a destination)
-- ---------------------------------------------------------------------------
SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', :'oltp_user', :'oltp_pass')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'oltp_user')
\gexec

SELECT format('CREATE DATABASE %I OWNER %I', :'oltp_db', :'oltp_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = :'oltp_db')
\gexec

-- Each app user may only connect to its own database.
SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', :'af_db') \gexec
SELECT format('REVOKE CONNECT ON DATABASE %I FROM PUBLIC', :'oltp_db') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'af_db', :'af_user') \gexec
SELECT format('GRANT CONNECT ON DATABASE %I TO %I', :'oltp_db', :'oltp_user') \gexec
