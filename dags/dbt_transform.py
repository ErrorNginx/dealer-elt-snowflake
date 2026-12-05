"""Transform BRONZE -> SILVER -> GOLD with dbt, rendered by Astronomer Cosmos.

Each dbt model / snapshot becomes one Airflow task that runs ``dbt build`` for
that node (TestBehavior.BUILD), so a model's tests run right after it and a
failing test stops everything downstream of it. Tests with several parents
(relationships) get their own task once all their parents are rebuilt.

- dbt lives in its own virtualenv (/opt/dbt_venv), so Cosmos calls it as a
  subprocess (InvocationMode.SUBPROCESS).
- Connection: dbt/profiles.yml (key-pair auth, role R_TRANSFORMER, WH_TRANSFORM).
- Packages: installed once with ``make dbt-deps`` (no ``dbt deps`` on every
  parse / task, which would need network and time each run).
- Test results of every run are appended to META.DQ_RESULTS (on-run-end hook).

Triggered after ``ingest_sources`` for each business day (``make demo``), so the
customer snapshot (SCD2) records one version per day.
"""

from __future__ import annotations

import os
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import InvocationMode, LoadMode, TestBehavior

DBT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/project/dbt"))
DBT_BIN = os.environ.get("DBT_EXECUTABLE_PATH", "/opt/dbt_venv/bin/dbt")

profile_config = ProfileConfig(
    profile_name="dealer_elt",
    target_name="prod",
    profiles_yml_filepath=DBT_DIR / "profiles.yml",
)


@dag(
    dag_id="dbt_transform",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["dbt", "cosmos", "silver", "gold"],
    doc_md=__doc__,
)
def dbt_transform():
    source_freshness = BashOperator(
        task_id="source_freshness",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} source freshness "
            "--target-path /tmp/dbt_freshness_target --log-path /tmp/dbt_freshness_logs"
        ),
    )

    dbt_build = DbtTaskGroup(
        group_id="dbt",
        project_config=ProjectConfig(DBT_DIR, install_dbt_deps=False),
        profile_config=profile_config,
        execution_config=ExecutionConfig(
            dbt_executable_path=DBT_BIN,
            invocation_mode=InvocationMode.SUBPROCESS,
        ),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            test_behavior=TestBehavior.BUILD,
            dbt_executable_path=DBT_BIN,
            invocation_mode=InvocationMode.SUBPROCESS,
            # Tests with several parents (e.g. relationships between two models)
            # run in their own task after ALL parents are rebuilt; inline they
            # would compare a fresh model against a stale one.
            should_detach_multiple_parents_tests=True,
        ),
    )

    # Tests that reference no model (e.g. the PII guard on GOLD) are not
    # rendered by Cosmos, so they run once at the end.
    governance_checks = BashOperator(
        task_id="governance_checks",
        bash_command=(
            f"cd {DBT_DIR} && {DBT_BIN} test --select tag:governance "
            "--target-path /tmp/dbt_governance_target --log-path /tmp/dbt_governance_logs"
        ),
    )

    source_freshness >> dbt_build >> governance_checks


dbt_transform()
