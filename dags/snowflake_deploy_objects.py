"""Deploy project-level Snowflake objects (manual trigger only).

Runs ``snowflake/10_objects.sql`` with the ``snowflake_admin`` connection
(role R_PIPELINE_ADMIN). The script is idempotent (CREATE ... IF NOT EXISTS),
so re-running it is safe.

Account-level setup (``00_account_setup.sql``) is NOT run here: it needs
ACCOUNTADMIN and is executed by a human in Snowsight.
"""

from __future__ import annotations

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag

SQL_DIR = "/opt/airflow/project/snowflake"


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
    SQLExecuteQueryOperator(
        task_id="apply_10_objects",
        conn_id="snowflake_admin",
        sql="10_objects.sql",
        split_statements=True,
        do_xcom_push=False,
    )


snowflake_deploy_objects()
