"""Extract-load one business day into Snowflake (LANDING -> BRONZE Iceberg).

- File feeds (one mapped task per feed in config/sources.yaml):
  local file -> PUT @LANDING.STG_DEALER_FILES -> DELETE + COPY INTO BRONZE.<table> (one transaction)
- Workshop Postgres -> dlt (incremental on updated_at) -> LANDING.OLTP_* (append-only change log)
- FX API (Frankfurter / ECB) -> raw JSON PUT @LANDING.STG_FX + dlt -> LANDING.FX_RATES
- Streams on LANDING + task BRONZE.TSK_MERGE_LANDING_TO_BRONZE (EXECUTE TASK ... AWAIT)
  MERGE the latest version per key into BRONZE Iceberg tables.
- check_bronze fails the run if any BRONZE key is duplicated (rerun safety).

Every load task appends a row to META.PIPELINE_RUNS.
    airflow dags trigger ingest_sources -c '{"business_date": "2026-12-01"}'
"""

from __future__ import annotations

from datetime import date, datetime, timezone

import pendulum
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import Param, dag, get_current_context, task

from generator.config import load_config

LOADER = "snowflake_loader"
TRANSFORMER = "snowflake_default"
ADMIN = "snowflake_admin"
DB = load_config()["snowflake"]["database"]
FILE_SOURCES = [s["name"] for s in load_config()["file_sources"]]
MERGE_TASK = f"{DB}.BRONZE.TSK_MERGE_LANDING_TO_BRONZE"

# Business keys that must be unique in BRONZE after every run.
UNIQUE_KEYS = {
    "CUSTOMERS": "customer_id",
    "VEHICLES": "vehicle_id",
    "SERVICE_WORK_ORDERS": "work_order_id",
    "SERVICE_LINES": "line_id",
    "FX_RATES": "rate_date, base_currency, quote_currency",
    # file feeds: one row per physical file row
    "DEALER_PARTS_SALES": "_source_name, _business_date, _source_file, _source_row",
    "PARTS_CATALOG": "_source_name, _business_date, _source_file, _source_row",
    "DEALERS": "_source_name, _business_date, _source_file, _source_row",
}


def _business_date() -> date:
    return date.fromisoformat(get_current_context()["params"]["business_date"])


def _log(source: str, rows: int, started: datetime, status: str) -> None:
    from ingestion.snowflake_utils import log_run

    ctx = get_current_context()
    log_run(LOADER, run_id=ctx["dag_run"].run_id, dag_id=ctx["dag"].dag_id,
            task_id=ctx["ti"].task_id, source=source, rows_loaded=rows,
            started_at=started, status=status)


@dag(
    dag_id="ingest_sources",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=3,
    default_args={"owner": "data-eng", "retries": 0},
    params={"business_date": Param("2026-12-01", type="string", format="date",
                                   description="Business day to load (YYYY-MM-DD)")},
    template_searchpath=["/opt/airflow/project/snowflake"],
    tags=["ingestion", "snowflake", "bronze"],
    doc_md=__doc__,
)
def ingest_sources():
    @task(map_index_template="{{ task.op_kwargs['source_name'] }}")
    def load_file(source_name: str) -> dict:
        from ingestion.file_loader import expected_rows, load_file_source

        started, day = datetime.now(timezone.utc), _business_date()
        result = load_file_source(LOADER, source_name, day)
        expected = expected_rows(source_name, day)
        status = "success" if result["rows_loaded"] == expected else "failed"
        _log(source_name, result["rows_loaded"], started, status)
        print({**result, "expected_rows": expected})
        if status != "success":
            raise ValueError(f"{source_name}: loaded {result['rows_loaded']} rows, file has {expected}")
        return result

    @task
    def load_oltp() -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        from ingestion.oltp_pipeline import run_oltp_pipeline

        started = datetime.now(timezone.utc)
        uri = PostgresHook(postgres_conn_id="workshop_oltp").get_uri()
        uri = uri.replace("postgres://", "postgresql://", 1)
        result = run_oltp_pipeline(uri)
        _log("workshop_oltp", sum(result["row_counts"].values()), started,
             "failed" if result["has_failed_jobs"] else "success")
        print(result)
        if result["has_failed_jobs"]:
            raise RuntimeError("dlt reported failed load jobs")
        return result

    @task
    def load_fx() -> dict:
        from ingestion.fx_pipeline import run_fx_pipeline

        started = datetime.now(timezone.utc)
        result = run_fx_pipeline(LOADER, _business_date())
        _log("fx_frankfurter", result["rows"], started, "success")
        print(result)
        return result

    deploy_streams_tasks = SQLExecuteQueryOperator(
        task_id="deploy_streams_tasks",
        conn_id=ADMIN,
        sql="30_streams_tasks.sql",
        split_statements=True,
        do_xcom_push=False,
    )

    @task
    def run_merge_task() -> dict:
        from ingestion.snowflake_utils import hook

        started = datetime.now(timezone.utc)
        row = hook(LOADER).get_first(f"EXECUTE TASK {MERGE_TASK} AWAIT")
        result = {"message": row[0], "graph_run_group_id": row[1], "status": row[2]}
        _log("merge_landing_to_bronze", 0, started, str(result["status"]).lower())
        print(result)
        if result["status"] not in ("SUCCEEDED", "SKIPPED"):
            raise RuntimeError(f"Merge task ended with {result}")
        return result

    @task
    def check_bronze() -> dict:
        from ingestion.snowflake_utils import hook

        h, counts, problems = hook(TRANSFORMER), {}, []
        for table, key in UNIQUE_KEYS.items():
            total, distinct = h.get_first(
                f"SELECT COUNT(*), COUNT(DISTINCT {key}) FROM {DB}.BRONZE.{table}")
            counts[table] = total
            if total != distinct:
                problems.append(f"{table}: {total - distinct} duplicate key(s) on ({key})")
        print({"bronze_row_counts": counts})
        if problems:
            raise ValueError("; ".join(problems))
        return counts

    files = load_file.expand(source_name=FILE_SOURCES)
    merge = load_oltp() >> load_fx() >> deploy_streams_tasks >> run_merge_task()
    [files, merge] >> check_bronze()


ingest_sources()
