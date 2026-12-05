"""Workshop Postgres -> Snowflake LANDING with dlt (incremental, append-only).

Each table is extracted with an incremental cursor on `updated_at`: dlt keeps the
last cursor value in its pipeline state (stored locally *and* in the destination
table _DLT_PIPELINE_STATE), so a rerun only picks up rows changed since the last
successful load. Rows are appended to LANDING.OLTP_<table> (a change log);
the Snowflake task in 30_streams_tasks.sql MERGEs the latest version per key
into the BRONZE Iceberg tables.
"""

from __future__ import annotations

from typing import Any

import dlt
from dlt.sources.sql_database import sql_database

from generator.config import DATA_ROOT, load_config
from ingestion.snowflake_utils import dlt_snowflake_credentials

PIPELINES_DIR = str(DATA_ROOT / ".dlt_pipelines")


def run_oltp_pipeline(pg_uri: str) -> dict[str, Any]:
    cfg = load_config()["oltp"]
    tables = {t["name"]: t for t in cfg["tables"]}
    source = sql_database(credentials=pg_uri, schema=cfg["schema"], table_names=list(tables))
    for name, t in tables.items():
        source.resources[name].apply_hints(
            table_name=t["landing_table"],
            write_disposition="append",
            incremental=dlt.sources.incremental(t["cursor"]),
        )
    pipeline = dlt.pipeline(
        pipeline_name="workshop_oltp_to_snowflake",
        destination=dlt.destinations.snowflake(credentials=dlt_snowflake_credentials()),
        dataset_name=cfg["landing_dataset"],
        pipelines_dir=PIPELINES_DIR,
    )
    info = pipeline.run(source)
    row_counts = pipeline.last_trace.last_normalize_info.row_counts
    return {
        "load_ids": list(info.loads_ids),
        "row_counts": {k: v for k, v in row_counts.items() if not k.startswith("_dlt")},
        "has_failed_jobs": info.has_failed_jobs,
    }
