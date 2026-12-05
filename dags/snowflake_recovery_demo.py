"""Time Travel recovery demo on GOLD.FCT_PARTS_SALES (manual trigger).

1. Record row count + HASH_AGG of the table.
2. "Accident": DELETE all lines of one dealer; keep the statement's query id.
3. Restore with Time Travel: INSERT the deleted rows back from
   ``BEFORE (STATEMENT => '<query id>')``.
4. Check count and HASH_AGG are identical to step 1.
5. DROP / UNDROP of a scratch table (clone of DIM_DEALER in META).
dbt creates transient tables (no Fail-safe), which still have Time Travel.
Standard Edition keeps 1 day of Time Travel (DATA_RETENTION_TIME_IN_DAYS = 1).
"""

from __future__ import annotations

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

TRANSFORMER = "snowflake_default"
TABLE = "DEALER_PROD.GOLD.FCT_PARTS_SALES"


@dag(
    dag_id="snowflake_recovery_demo",
    schedule=None,
    start_date=pendulum.datetime(2026, 12, 1, tz="Asia/Jakarta"),
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "data-eng", "retries": 0},
    tags=["snowflake", "time-travel", "demo"],
    params={"dealer_code": Param("JKT01", type="string")},
    doc_md=__doc__,
)
def snowflake_recovery_demo():
    @task
    def delete_and_restore() -> dict:
        from ingestion.snowflake_utils import hook

        dealer = get_current_context()["params"]["dealer_code"]
        conn = hook(TRANSFORMER).get_conn()
        cur = conn.cursor()
        try:
            fingerprint = f"SELECT COUNT(*), HASH_AGG(*) FROM {TABLE}"
            before = cur.execute(fingerprint).fetchone()
            cur.execute(f"DELETE FROM {TABLE} WHERE dealer_code = %s", (dealer,))
            deleted, delete_qid = cur.rowcount, cur.sfqid
            after_delete = cur.execute(fingerprint).fetchone()
            cur.execute(
                f"INSERT INTO {TABLE} SELECT * FROM {TABLE} BEFORE (STATEMENT => %s) "
                "WHERE dealer_code = %s", (delete_qid, dealer))
            restored = cur.rowcount
            after_restore = cur.execute(fingerprint).fetchone()
            retention = cur.execute(
                f"SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN TABLE {TABLE}").fetchone()[1]
        finally:
            cur.close()
            conn.close()
        result = {
            "dealer_code": dealer, "delete_query_id": delete_qid, "rows_deleted": deleted,
            "rows_restored": restored, "retention_days": retention,
            "before": [before[0], str(before[1])],
            "after_delete": [after_delete[0], str(after_delete[1])],
            "after_restore": [after_restore[0], str(after_restore[1])],
        }
        print(result)
        if tuple(after_restore) != tuple(before) or deleted == 0:
            raise ValueError("Time Travel restore did not bring the table back to its original state")
        return result

    @task
    def drop_and_undrop() -> dict:
        from ingestion.snowflake_utils import hook

        h = hook(TRANSFORMER)
        t = "DEALER_PROD.META.TT_DEMO_DIM_DEALER"
        # dbt builds transient tables by default, so the clone must be transient too.
        h.run([f"CREATE OR REPLACE TRANSIENT TABLE {t} CLONE DEALER_PROD.GOLD.DIM_DEALER", f"DROP TABLE {t}"])
        try:
            h.get_first(f"SELECT COUNT(*) FROM {t}")
            raise ValueError("table still readable after DROP")
        except Exception as exc:  # expected: does not exist
            dropped_error = str(exc).splitlines()[0][:120]
        h.run(f"UNDROP TABLE {t}")
        rows = h.get_first(f"SELECT COUNT(*) FROM {t}")[0]
        h.run(f"DROP TABLE {t}")
        result = {"after_drop": dropped_error, "rows_after_undrop": rows}
        print(result)
        if not rows:
            raise ValueError("UNDROP returned an empty table")
        return result

    delete_and_restore() >> drop_and_undrop()


snowflake_recovery_demo()
