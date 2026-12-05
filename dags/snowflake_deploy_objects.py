"""Deploy project-level Snowflake objects (manual trigger only).

Runs, in order, with the ``snowflake_admin`` connection (role R_PIPELINE_ADMIN):
  - ``snowflake/10_objects.sql``  file formats, stages, META tables
  - ``snowflake/20_bronze.sql``   BRONZE Iceberg tables (+ grants)
  - ``snowflake/40_transform_grants.sql``  extra schema privileges for dbt
Both scripts are idempotent (CREATE ... IF NOT EXISTS), so re-running is safe.

``30_streams_tasks.sql`` is applied by ``ingest_sources`` (it needs the LANDING
tables that dlt creates on its first load). Account-level setup
(``00_account_setup.sql`` / ``01_task_grants.sql``) needs SECURITYADMIN or
ACCOUNTADMIN and is run by a human in Snowsight.
"""

from __future__ import annotations

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import chain, dag

SQL_DIR = "/opt/airflow/project/snowflake"
SCRIPTS = ["10_objects.sql", "20_bronze.sql", "40_transform_grants.sql"]


@dag(
    dag_id="snowflake_deploy_objects",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["snowflake", "deploy"],
    template_searchpath=[SQL_DIR],
    doc_md=__doc__,
)
def snowflake_deploy_objects():
    chain(*[
        SQLExecuteQueryOperator(
            task_id=f"apply_{script.removesuffix('.sql')}",
            conn_id="snowflake_admin",
            sql=script,
            split_statements=True,
            do_xcom_push=False,
        )
        for script in SCRIPTS
    ])


snowflake_deploy_objects()
