"""Local stack health check.

Verifies that the Airflow workers can
  1. reach the workshop OLTP Postgres database (connection id ``workshop_oltp``,
     defined as the env var ``AIRFLOW_CONN_WORKSHOP_OLTP`` in docker-compose), and
  2. run dbt from its isolated virtualenv (``/opt/dbt_venv``).
"""

from __future__ import annotations

import os
import subprocess

import pendulum
from airflow.sdk import dag, task

DBT_EXECUTABLE = os.environ.get("DBT_EXECUTABLE_PATH", "/opt/dbt_venv/bin/dbt")


@dag(
    dag_id="healthcheck_local",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["healthcheck", "local"],
    doc_md=__doc__,
)
def healthcheck_local():
    @task
    def check_oltp_connection() -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        hook = PostgresHook(postgres_conn_id="workshop_oltp")
        row = hook.get_first("SELECT current_database(), current_user, version()")
        result = {"database": row[0], "user": row[1], "server": row[2].split(",")[0]}
        print(f"OLTP connection OK: {result}")
        return result

    @task
    def check_dbt_version() -> str:
        out = subprocess.run(
            [DBT_EXECUTABLE, "--version"],
            capture_output=True,
            text=True,
            check=True,
            timeout=120,
        ).stdout
        print(out)
        core_line = next(line for line in out.splitlines() if "installed:" in line)
        return core_line.split("installed:")[1].strip()

    check_oltp_connection()
    check_dbt_version()


healthcheck_local()
