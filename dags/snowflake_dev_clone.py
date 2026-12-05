"""Create DEALER_DEV as a zero-copy clone of DEALER_PROD (manual trigger).

1. ``CREATE OR REPLACE DATABASE DEALER_DEV CLONE DEALER_PROD`` (R_PIPELINE_ADMIN,
   needs CREATE DATABASE: snowflake/02_delivery_grants.sql). Metadata-only: no
   data is copied, storage is shared until one side changes.
2. Grant USAGE on the new database (child objects keep their grants).
3. Suspend the cloned Dynamic Table so DEV never spends refresh credits.
4. Compare row counts PROD vs DEV for every BRONZE / SILVER / GOLD table.
5. Prove DEV is writable and isolated: ``dbt build --target dev`` for two
   models, then check PROD was not touched.
Run again any time to reset DEV to the current PROD state.
"""

from __future__ import annotations

import os

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task

ADMIN, TRANSFORMER = "snowflake_admin", "snowflake_default"
DBT_DIR = "/opt/airflow/project/dbt"
DBT_BIN = os.environ.get("DBT_EXECUTABLE_PATH", "/opt/dbt_venv/bin/dbt")


@dag(
    dag_id="snowflake_dev_clone",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["snowflake", "dev", "clone"],
    doc_md=__doc__,
)
def snowflake_dev_clone():
    clone = SQLExecuteQueryOperator(
        task_id="clone_database",
        conn_id=ADMIN,
        sql=[
            (
                "CREATE OR REPLACE DATABASE DEALER_DEV CLONE DEALER_PROD "
                "COMMENT = 'Zero-copy clone of DEALER_PROD for development (DAG snowflake_dev_clone)'"
            ),
            "GRANT USAGE ON DATABASE DEALER_DEV TO ROLE R_TRANSFORMER",
            "GRANT USAGE ON DATABASE DEALER_DEV TO ROLE R_LOADER",
        ],
        do_xcom_push=False,
    )

    suspend_dt = SQLExecuteQueryOperator(
        task_id="suspend_dev_dynamic_table",
        conn_id=TRANSFORMER,
        sql="ALTER DYNAMIC TABLE DEALER_DEV.GOLD.AGG_DAILY_DEALER_REVENUE_IDR SUSPEND",
        do_xcom_push=False,
    )

    @task
    def compare_counts() -> dict:
        from ingestion.snowflake_utils import hook

        h = hook(ADMIN)
        tables = h.get_records(
            "SELECT table_schema, table_name FROM DEALER_PROD.INFORMATION_SCHEMA.TABLES "
            "WHERE table_schema IN ('BRONZE', 'SILVER', 'GOLD') AND table_type <> 'VIEW' "
            "ORDER BY 1, 2")
        result, diff = {}, []
        for schema, name in tables:
            prod = h.get_first(f"SELECT COUNT(*) FROM DEALER_PROD.{schema}.{name}")[0]
            dev = h.get_first(f"SELECT COUNT(*) FROM DEALER_DEV.{schema}.{name}")[0]
            result[f"{schema}.{name}"] = {"prod": prod, "dev": dev}
            if prod != dev:
                diff.append(name)
        print(result)
        if diff:
            raise ValueError(f"row counts differ after clone: {diff}")
        return result

    dbt_dev = BashOperator(
        task_id="dbt_build_dev",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} build --target dev --select stg_dealers dim_dealer "
            "--target-path /tmp/dbt_dev_target --log-path /tmp/dbt_dev_logs"
        ),
    )

    @task
    def check_isolation() -> dict:
        from ingestion.snowflake_utils import hook

        h = hook(TRANSFORMER)
        q = ("SELECT MAX(last_altered) FROM {db}.INFORMATION_SCHEMA.TABLES "
             "WHERE table_schema = 'GOLD' AND table_name = 'DIM_DEALER'")
        dev, prod = h.get_first(q.format(db="DEALER_DEV"))[0], h.get_first(q.format(db="DEALER_PROD"))[0]
        print({"dev_dim_dealer_last_altered": str(dev), "prod_dim_dealer_last_altered": str(prod)})
        if not dev > prod:
            raise ValueError("dbt --target dev did not write to DEALER_DEV only")
        return {"dev": str(dev), "prod": str(prod)}

    clone >> suspend_dt >> compare_counts() >> dbt_dev >> check_isolation()


snowflake_dev_clone()
