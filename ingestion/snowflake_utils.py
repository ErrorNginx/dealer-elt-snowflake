"""Small helpers around the Airflow Snowflake hook."""

from __future__ import annotations

import os
from datetime import datetime, timezone
from typing import Any


def hook(conn_id: str):
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    return SnowflakeHook(snowflake_conn_id=conn_id)


def dlt_snowflake_credentials(role_env: str = "SNOWFLAKE_LOADER_ROLE",
                              warehouse_env: str = "SNOWFLAKE_LOADER_WAREHOUSE") -> dict[str, Any]:
    """Credentials for dlt's Snowflake destination (key-pair auth, loader role)."""
    creds = {
        "database": os.environ["SNOWFLAKE_DATABASE"],
        "host": os.environ["SNOWFLAKE_ACCOUNT"],  # dlt calls the account identifier "host"
        "username": os.environ["SNOWFLAKE_USER"],
        "role": os.environ.get(role_env, "R_LOADER"),
        "warehouse": os.environ.get(warehouse_env, "WH_LOAD"),
        "private_key_path": os.environ["SNOWFLAKE_PRIVATE_KEY_PATH"],
    }
    if os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"):
        creds["private_key_passphrase"] = os.environ["SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"]
    return creds


def log_run(conn_id: str, *, run_id: str, dag_id: str, task_id: str, source: str,
            rows_loaded: int, started_at: datetime, status: str) -> None:
    """Append one row to META.PIPELINE_RUNS."""
    db = os.environ.get("SNOWFLAKE_DATABASE", "DEALER_PROD")
    hook(conn_id).run(
        f"""INSERT INTO {db}.META.PIPELINE_RUNS
              (run_id, dag_id, task_id, source, rows_loaded, started_at, finished_at, status)
            VALUES (%(run_id)s, %(dag_id)s, %(task_id)s, %(source)s, %(rows)s,
                    %(started)s, %(finished)s, %(status)s)""",
        parameters={
            "run_id": run_id, "dag_id": dag_id, "task_id": task_id, "source": source,
            "rows": rows_loaded, "started": started_at.isoformat(),
            "finished": datetime.now(timezone.utc).isoformat(), "status": status,
        },
    )
