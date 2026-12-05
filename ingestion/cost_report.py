"""Print the project's real Snowflake credit usage (``make costs``).

Reads SNOWFLAKE.ACCOUNT_USAGE with role R_PIPELINE_ADMIN, which needs the
SNOWFLAKE.USAGE_VIEWER database role (snowflake/02_delivery_grants.sql item 4).
QUERY_HISTORY is not read: it needs GOVERNANCE_VIEWER, which this project does not request.
ACCOUNT_USAGE lags by up to 3 hours (cloud-services columns up to 6 hours), so
recent hours may be missing; SHOW RESOURCE MONITORS is real time.
"""

from __future__ import annotations

import os

from ingestion.snowflake_utils import hook

SINCE = os.environ.get("COST_SINCE", "2026-12-05")

QUERIES = {
    "Credits per warehouse per day (WAREHOUSE_METERING_HISTORY)": f"""
        SELECT warehouse_name, DATE_TRUNC('day', start_time)::DATE AS day,
               ROUND(SUM(credits_used_compute), 4)        AS compute,
               ROUND(SUM(credits_used_cloud_services), 4) AS cloud_services,
               ROUND(SUM(credits_used), 4)                AS total
        FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
        WHERE warehouse_name IN ('WH_LOAD', 'WH_TRANSFORM')
          AND start_time >= '{SINCE}'::TIMESTAMP_LTZ
        GROUP BY 1, 2 ORDER BY 2, 1""",
    "Storage of the project databases (DATABASE_STORAGE_USAGE_HISTORY, bytes)": f"""
        SELECT usage_date, database_name, average_database_bytes, average_failsafe_bytes
        FROM SNOWFLAKE.ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY
        WHERE database_name IN ('DEALER_PROD', 'DEALER_DEV')
          AND usage_date >= '{SINCE}'::DATE
        ORDER BY 1, 2""",
}


def main() -> None:
    h = hook("snowflake_admin")
    cur = h.get_conn().cursor()
    cur.execute("SHOW RESOURCE MONITORS LIKE 'RM_DEALER_ELT'")
    cols = [d[0] for d in cur.description]
    for row in cur.fetchall():
        rm = dict(zip(cols, row, strict=True))
        print(f"\n== Resource monitor (real time): {rm['name']} used {rm['used_credits']} "
              f"of {rm['credit_quota']} credits, remaining {rm['remaining_credits']}")
    for title, sql in QUERIES.items():
        print(f"\n== {title}")
        cur.execute(sql)
        print(" | ".join(d[0] for d in cur.description))
        for row in cur.fetchall():
            print(" | ".join(str(v) for v in row))


if __name__ == "__main__":
    main()
