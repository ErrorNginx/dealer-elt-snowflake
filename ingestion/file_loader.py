"""Load one file feed for one business day: local file -> internal stage -> BRONZE (Iceberg).

Idempotent per (source, business_date):
  1. PUT ... OVERWRITE = TRUE to <stage>/<path>/dt=<date>/
  2. in ONE transaction: DELETE the rows of that source+date, then
     COPY INTO ... FORCE = TRUE from that stage folder.
A rerun therefore replaces the day's rows instead of appending a second copy,
also when a dealer re-delivers a corrected file.

The COPY uses a transformation SELECT built from config/sources.yaml:
  csv            -> $<position> (column order = field_map order, header skipped)
  json / parquet -> $1:"<key>"  (xlsx is converted to parquet first)
All business columns land as VARCHAR (raw); cleaning happens in SILVER (dbt).
"""

from __future__ import annotations

import os
import tempfile
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from generator.config import file_name, file_source, landing_dir, load_config

METADATA_COLUMNS = ["_source_name", "_business_date", "_source_file", "_source_row", "_loaded_at"]
FILE_FORMATS = {
    "csv": "LANDING.FF_CSV",
    "json": "LANDING.FF_JSON",
    "parquet": "LANDING.FF_PARQUET",
    "xlsx": "LANDING.FF_PARQUET",  # converted before upload
}


def _db() -> str:
    return os.environ.get("SNOWFLAKE_DATABASE") or load_config()["snowflake"]["database"]


def stage_folder(src: dict[str, Any], day: date) -> str:
    cfg = load_config()
    return f"@{_db()}.{cfg['snowflake']['file_stage']}/{src['path']}/dt={day.isoformat()}/"


def build_copy_sql(src: dict[str, Any], day: date, cfg: dict[str, Any] | None = None) -> str:
    cfg = cfg or load_config()
    entity = cfg["entities"][src["entity"]]
    field_map: dict[str, str] = src["field_map"]
    file_cols = list(field_map.values())
    exprs = []
    for col in entity["columns"]:
        if col not in field_map:
            exprs.append("NULL")
        elif src["format"] == "csv":
            exprs.append(f"${file_cols.index(field_map[col]) + 1}")
        else:
            key = field_map[col].replace('"', '""')
            exprs.append(f'$1:"{key}"::VARCHAR')
    exprs += [f"'{src['name']}'", f"'{day.isoformat()}'::DATE", "METADATA$FILENAME",
              "METADATA$FILE_ROW_NUMBER", "CURRENT_TIMESTAMP()"]
    target_cols = ", ".join(entity["columns"] + METADATA_COLUMNS)
    select = ",\n       ".join(exprs)
    return (
        f"COPY INTO {_db()}.{entity['target_table']} ({target_cols})\n"
        f"FROM (SELECT {select}\n      FROM {stage_folder(src, day)})\n"
        f"FILE_FORMAT = (FORMAT_NAME = '{_db()}.{FILE_FORMATS[src['format']]}')\n"
        f"FORCE = TRUE\nON_ERROR = ABORT_STATEMENT"
    )


def build_delete_sql(src: dict[str, Any], cfg: dict[str, Any] | None = None) -> str:
    cfg = cfg or load_config()
    table = cfg["entities"][src["entity"]]["target_table"]
    return (f"DELETE FROM {_db()}.{table} "
            f"WHERE _source_name = %(source)s AND _business_date = %(day)s::DATE")


def expected_rows(source_name: str, day: date) -> int:
    """Number of data rows in the local file (used to verify the COPY)."""
    src = file_source(source_name)
    path = landing_dir(src, day) / file_name(src, day)
    fmt = src["format"]
    if fmt == "csv":
        return len(pd.read_csv(path, dtype=str, keep_default_na=False))
    if fmt == "json":
        return len(pd.read_json(path, dtype=False))
    if fmt == "parquet":
        return len(pd.read_parquet(path))
    return len(pd.read_excel(path, dtype=str))


def _upload_path(src: dict[str, Any], day: date, tmp: Path) -> Path:
    path = landing_dir(src, day) / file_name(src, day)
    if not path.exists():
        raise FileNotFoundError(f"{src['name']}: expected file {path} (run generate_daily first)")
    if src["format"] == "xlsx":
        out = tmp / (path.stem + ".parquet")
        pd.read_excel(path, dtype=str).to_parquet(out, index=False)
        return out
    return path


def load_file_source(conn_id: str, source_name: str, day: date) -> dict[str, Any]:
    from ingestion.snowflake_utils import hook

    src = file_source(source_name)
    conn = hook(conn_id).get_conn()
    cur = conn.cursor()
    try:
        with tempfile.TemporaryDirectory() as tmp:
            upload = _upload_path(src, day, Path(tmp))
            cur.execute(f"REMOVE {stage_folder(src, day)}")
            cur.execute(f"PUT 'file://{upload}' {stage_folder(src, day)} AUTO_COMPRESS = TRUE OVERWRITE = TRUE")
            put = cur.fetchall()
        cur.execute("BEGIN")
        cur.execute(build_delete_sql(src), {"source": src["name"], "day": day.isoformat()})
        deleted = cur.rowcount
        cur.execute(build_copy_sql(src, day))
        copy_result = cur.fetchall()
        cur.execute("COMMIT")
    except Exception:
        cur.execute("ROLLBACK")
        raise
    finally:
        cur.close()
        conn.close()
    rows_loaded = sum(int(r[3]) for r in copy_result if len(r) > 3 and str(r[3]).isdigit())
    return {
        "source": src["name"],
        "business_date": day.isoformat(),
        "uploaded": [r[0] for r in put],
        "rows_deleted_before_reload": deleted,
        "rows_loaded": rows_loaded,
        "copy_status": [r[1] for r in copy_result],
    }
