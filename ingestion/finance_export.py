"""Daily finance CSV feed: GOLD -> COPY INTO @EXPORT.STG_FINANCE -> GET -> manifest.

For one business day:
  1. refresh the Dynamic Table GOLD.AGG_DAILY_DEALER_REVENUE_IDR (so the feed is
     never older than the last load, whatever its TARGET_LAG)
  2. count the rows and compute HASH_AGG over them (content checksum in Snowflake)
  3. REMOVE + COPY INTO @EXPORT.STG_FINANCE/finance/dt=<day>/<file>.csv
     (HEADER = TRUE, SINGLE = TRUE, OVERWRITE = TRUE) -> rerun-safe
  4. GET the file to exports/finance/dt=<day>/, check row count, SHA-256 it
  5. write manifest.json next to it and PUT it to the same stage folder
"""

from __future__ import annotations

import csv
import hashlib
import json
import os
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from generator.config import PROJECT_ROOT

EXPORT_ROOT = Path(os.environ.get("EXPORT_ROOT", PROJECT_ROOT / "exports"))
SOURCE_TABLE = "GOLD.AGG_DAILY_DEALER_REVENUE_IDR"
COLUMNS = [
    "revenue_date", "dealer_code", "dealer_name", "parts_revenue_idr", "service_revenue_idr",
    "total_revenue_idr", "parts_lines", "parts_lines_missing_qty", "service_orders_done",
]


def _db() -> str:
    return os.environ.get("SNOWFLAKE_DATABASE", "DEALER_PROD")


def stage_folder(day: date) -> str:
    return f"@{_db()}.EXPORT.STG_FINANCE/finance/dt={day.isoformat()}/"


def file_name(day: date) -> str:
    return f"daily_dealer_revenue_{day:%Y%m%d}.csv"


def feed_query(day: date) -> str:
    db = _db()
    return (
        f"SELECT a.revenue_date, a.dealer_code, d.dealer_name, a.parts_revenue_idr, "
        f"a.service_revenue_idr, a.total_revenue_idr, a.parts_lines, "
        f"a.parts_lines_missing_qty, a.service_orders_done "
        f"FROM {db}.{SOURCE_TABLE} a "
        f"LEFT JOIN {db}.GOLD.DIM_DEALER d ON d.dealer_code = a.dealer_code "
        f"WHERE a.revenue_date = '{day.isoformat()}'::DATE "
        f"ORDER BY a.dealer_code"
    )


def build_copy_sql(day: date) -> str:
    return (
        f"COPY INTO {stage_folder(day)}{file_name(day)}\n"
        f"FROM ({feed_query(day)})\n"
        f"FILE_FORMAT = (FORMAT_NAME = '{_db()}.EXPORT.FF_CSV_EXPORT')\n"
        f"HEADER = TRUE\nSINGLE = TRUE\nOVERWRITE = TRUE"
    )


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 16), b""):
            h.update(chunk)
    return h.hexdigest()


def export_day(conn_id: str, day: date, run_id: str = "") -> dict[str, Any]:
    from ingestion.snowflake_utils import hook

    out_dir = EXPORT_ROOT / "finance" / f"dt={day.isoformat()}"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.iterdir():  # rerun: start from an empty local folder
        old.unlink()

    conn = hook(conn_id).get_conn()
    cur = conn.cursor()
    try:
        cur.execute(f"ALTER DYNAMIC TABLE {_db()}.{SOURCE_TABLE} REFRESH")
        cur.execute(f"SELECT COUNT(*), HASH_AGG(*) FROM ({feed_query(day)})")
        expected_rows, hash_agg = cur.fetchone()
        cur.execute(f"REMOVE {stage_folder(day)}")
        rows_unloaded = 0
        if expected_rows:
            cur.execute(build_copy_sql(day))
            rows_unloaded = int(cur.fetchone()[0])
            cur.execute(f"GET {stage_folder(day)}{file_name(day)} 'file://{out_dir}/'")
        manifest: dict[str, Any] = {
            "feed": "finance_daily_dealer_revenue",
            "business_date": day.isoformat(),
            "source_table": f"{_db()}.{SOURCE_TABLE}",
            "file": file_name(day) if expected_rows else None,
            "columns": COLUMNS,
            "row_count": rows_unloaded,
            "hash_agg": str(hash_agg) if hash_agg is not None else None,
            "generated_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "airflow_run_id": run_id,
        }
        if expected_rows:
            csv_path = out_dir / file_name(day)
            with csv_path.open(newline="", encoding="utf-8") as f:
                reader = csv.reader(f)
                header = next(reader)
                data_rows = sum(1 for _ in reader)
            if [h.lower() for h in header] != COLUMNS:
                raise ValueError(f"unexpected header {header}")
            if not (data_rows == rows_unloaded == expected_rows):
                raise ValueError(f"row count mismatch: file={data_rows} copy={rows_unloaded} "
                                 f"query={expected_rows}")
            manifest["sha256"] = sha256(csv_path)
            manifest["bytes"] = csv_path.stat().st_size
        manifest_path = out_dir / "manifest.json"
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
        cur.execute(f"PUT 'file://{manifest_path}' {stage_folder(day)} "
                    "AUTO_COMPRESS = FALSE OVERWRITE = TRUE")
        cur.execute(f"LIST {stage_folder(day)}")
        manifest["stage_files"] = sorted(r[0] for r in cur.fetchall())
    finally:
        cur.close()
        conn.close()
    return manifest
