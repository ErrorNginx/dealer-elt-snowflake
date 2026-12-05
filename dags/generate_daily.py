"""Generate one business day of synthetic source data.

1. Dealer + HQ files in each feed's own format (config/sources.yaml) under data/landing/,
   with labelled data-quality issues (data/labels/).
2. One day of activity in the workshop Postgres database (workshop_oltp).

Trigger with a business date, oldest first (the workshop simulation runs days in order):
    airflow dags trigger generate_daily -c '{"business_date": "2026-12-01"}'
"""

from __future__ import annotations

from datetime import date

import pendulum
from airflow.sdk import Param, dag, get_current_context, task


def _business_date() -> date:
    return date.fromisoformat(get_current_context()["params"]["business_date"])


@dag(
    dag_id="generate_daily",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    params={"business_date": Param("2026-12-01", type="string", format="date",
                                   description="Business day to generate (YYYY-MM-DD)")},
    tags=["generator", "sources"],
    doc_md=__doc__,
)
def generate_daily():
    @task
    def generate_files() -> dict:
        from generator.dealer_files import generate_files as gen

        summary = gen(_business_date())
        print(summary)
        return summary

    @task
    def simulate_workshop() -> dict:
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        from generator.oltp_sim import simulate_day

        conn = PostgresHook(postgres_conn_id="workshop_oltp").get_conn()
        try:
            summary = simulate_day(conn, _business_date())
        finally:
            conn.close()
        print(summary)
        return summary

    generate_files() >> simulate_workshop()


generate_daily()
