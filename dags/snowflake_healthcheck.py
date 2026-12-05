"""Snowflake health check.

1. Opens a session with the default (transformer) connection and reports
   version, role, warehouse and database.
2. Checks that the stages from ``snowflake/10_objects.sql`` exist, each one
   through the role that is supposed to use it (RBAC check):
   LANDING stages via ``snowflake_loader``, EXPORT stage via ``snowflake_default``.
3. Appends one row to ``META.PIPELINE_RUNS`` and reads it back.

Only step 3 needs a running warehouse (WH_TRANSFORM, auto-resume/suspend).
"""

from __future__ import annotations

import pendulum
from airflow.sdk import dag, get_current_context, task

DATABASE = "DEALER_PROD"
EXPECTED_STAGES = {
    # schema: (connection id, expected stage names)
    "LANDING": ("snowflake_loader", {"STG_DEALER_FILES", "STG_FX"}),
    "EXPORT": ("snowflake_default", {"STG_FINANCE"}),
}


def _snowflake_hook(conn_id: str):
    from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

    return SnowflakeHook(snowflake_conn_id=conn_id)


def _column(cursor, name: str) -> list:
    """Return one column (by name) of a SHOW result."""
    idx = [d[0].lower() for d in cursor.description].index(name)
    return [row[idx] for row in cursor.fetchall()]


@dag(
    dag_id="snowflake_healthcheck",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["healthcheck", "snowflake"],
    doc_md=__doc__,
)
def snowflake_healthcheck():
    @task
    def session_info() -> dict:
        row = _snowflake_hook("snowflake_default").get_first(
            "SELECT CURRENT_VERSION(), CURRENT_ROLE(), CURRENT_WAREHOUSE(), CURRENT_DATABASE()"
        )
        info = dict(zip(["version", "role", "warehouse", "database"], row, strict=True))
        print(f"Snowflake session: {info}")
        if info["database"] != DATABASE:
            raise ValueError(f"Expected database {DATABASE}, got {info['database']}")
        return info

    @task
    def check_stages() -> dict:
        found_all: dict[str, list[str]] = {}
        for schema, (conn_id, expected) in EXPECTED_STAGES.items():
            names = _snowflake_hook(conn_id).run(
                f"SHOW STAGES IN SCHEMA {DATABASE}.{schema}",
                handler=lambda cur: _column(cur, "name"),
            )
            found = set(names or [])
            print(f"{schema} via {conn_id}: {sorted(found)}")
            missing = expected - found
            if missing:
                raise ValueError(f"Missing stages in {schema} (as {conn_id}): {sorted(missing)}")
            found_all[schema] = sorted(found)
        return found_all

    @task
    def log_pipeline_run() -> int:
        ctx = get_current_context()
        run_id = ctx["dag_run"].run_id
        hook = _snowflake_hook("snowflake_default")
        hook.run(
            f"""
            INSERT INTO {DATABASE}.META.PIPELINE_RUNS
              (run_id, dag_id, task_id, source, rows_loaded, started_at, finished_at, status)
            VALUES
              (%(run_id)s, %(dag_id)s, %(task_id)s, 'healthcheck', 0,
               %(started_at)s, CURRENT_TIMESTAMP(), 'success')
            """,
            parameters={
                "run_id": run_id,
                "dag_id": ctx["dag"].dag_id,
                "task_id": ctx["ti"].task_id,
                "started_at": ctx["dag_run"].start_date.isoformat(),
            },
        )
        count = hook.get_first(
            f"SELECT COUNT(*) FROM {DATABASE}.META.PIPELINE_RUNS WHERE run_id = %(run_id)s",
            parameters={"run_id": run_id},
        )[0]
        print(f"META.PIPELINE_RUNS rows for {run_id}: {count}")
        if count < 1:
            raise ValueError("Inserted row not found in META.PIPELINE_RUNS")
        return count

    session_info() >> check_stages() >> log_pipeline_run()


snowflake_healthcheck()
