"""Deliver the daily finance CSV feed for one business day.

GOLD.AGG_DAILY_DEALER_REVENUE_IDR (Dynamic Table) -> COPY INTO
@EXPORT.STG_FINANCE/finance/dt=<day>/ (CSV with header) -> GET to exports/ ->
manifest.json (row count, SHA-256 of the file, HASH_AGG of the rows) uploaded
next to the CSV. Safe to rerun: the stage folder and local folder are replaced.

    airflow dags trigger export_finance -c '{"business_date": "2026-12-03"}'
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

TRANSFORMER = "snowflake_default"


@dag(
    dag_id="export_finance",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["export", "finance", "gold"],
    params={"business_date": Param("2026-12-01", type="string", format="date")},
    doc_md=__doc__,
)
def export_finance():
    @task
    def export_csv() -> dict:
        from ingestion.finance_export import export_day
        from ingestion.snowflake_utils import log_run

        ctx = get_current_context()
        day = date.fromisoformat(ctx["params"]["business_date"])
        started = datetime.now(UTC)
        manifest = export_day(TRANSFORMER, day, run_id=ctx["dag_run"].run_id)
        log_run(TRANSFORMER, run_id=ctx["dag_run"].run_id, dag_id=ctx["dag"].dag_id,
                task_id=ctx["ti"].task_id, source="finance_daily_dealer_revenue",
                rows_loaded=manifest["row_count"], started_at=started, status="success")
        print(manifest)
        return manifest

    export_csv()


export_finance()
