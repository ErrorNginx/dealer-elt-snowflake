"""Prove the PII governance in GOLD with real queries per role (manual trigger).

- R_TRANSFORMER and R_ANALYST run the same query on GOLD.V_CUSTOMER_SAFE:
  the transformer sees real contact details, the analyst only masked values.
- R_ANALYST cannot read SILVER (where the unmasked customer table lives).
- R_ANALYST cannot read the definition of the secure view.
Needs R_ANALYST granted to SVC_AIRFLOW (snowflake/02_delivery_grants.sql, item 3).
"""

from __future__ import annotations

import pendulum
from airflow.sdk import dag, task

QUERY = ("SELECT customer_id, full_name, phone, email "
         "FROM DEALER_PROD.GOLD.V_CUSTOMER_SAFE ORDER BY customer_id LIMIT 3")


@dag(
    dag_id="governance_proof",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["governance", "pii", "demo"],
    doc_md=__doc__,
)
def governance_proof():
    @task
    def compare_roles() -> dict:
        from ingestion.snowflake_utils import hook

        transformer = hook("snowflake_default").get_records(QUERY)
        analyst_hook = hook("snowflake_analyst")
        role = analyst_hook.get_first("SELECT CURRENT_ROLE(), CURRENT_SECONDARY_ROLES()")
        analyst = analyst_hook.get_records(QUERY)

        def denied(sql: str) -> str:
            try:
                analyst_hook.get_records(sql)
                return "ALLOWED"
            except Exception as exc:
                return "DENIED: " + str(exc).splitlines()[0][:100]

        result = {
            "analyst_session": list(role),
            "as_R_TRANSFORMER": [list(map(str, r)) for r in transformer],
            "as_R_ANALYST": [list(map(str, r)) for r in analyst],
            "analyst_reads_silver": denied("SELECT COUNT(*) FROM DEALER_PROD.SILVER.STG_CUSTOMERS"),
            "analyst_reads_view_ddl": denied("SELECT GET_DDL('VIEW', 'DEALER_PROD.GOLD.V_CUSTOMER_SAFE')"),
        }
        print(result)
        masked = all(r[1].endswith("*****") and r[3].startswith("*****@") for r in result["as_R_ANALYST"])
        clear = all("*" not in r[3] for r in result["as_R_TRANSFORMER"])
        if not (masked and clear and result["analyst_reads_silver"].startswith("DENIED")):
            raise ValueError(f"governance check failed: {result}")
        return result

    compare_roles()


governance_proof()
