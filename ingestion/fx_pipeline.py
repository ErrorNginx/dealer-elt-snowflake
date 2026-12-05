"""FX rates (ECB reference rates via the Frankfurter API) -> Snowflake.

The Snowflake trial has no external network access, so Airflow fetches the API:
  1. GET {base_url}/{start}..{end}?base=<USD|JPY>&symbols=IDR  (lookback window
     covers weekends and holidays, when the ECB publishes no rates)
  2. keep the raw JSON response: local data/landing/fx/... and PUT to @LANDING.STG_FX
  3. dlt appends one row per (date, base, quote) to LANDING.FX_RATES; the MERGE
     task de-duplicates overlapping windows into BRONZE.FX_RATES.
"""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from typing import Any

import dlt
import requests

from generator.config import DATA_ROOT, load_config
from ingestion.oltp_pipeline import PIPELINES_DIR
from ingestion.snowflake_utils import dlt_snowflake_credentials, hook


def fetch_rates(day: date) -> tuple[list[dict], list[tuple[str, dict]]]:
    cfg = load_config()["fx"]
    start = day - timedelta(days=cfg["lookback_days"])
    fetched_at = datetime.now(timezone.utc)
    rows, raw = [], []
    for base in cfg["bases"]:
        resp = requests.get(
            f"{cfg['base_url']}/{start.isoformat()}..{day.isoformat()}",
            params={"base": base, "symbols": cfg["quote"]},
            timeout=30,
        )
        resp.raise_for_status()
        payload = resp.json()
        raw.append((base, payload))
        for rate_date, quotes in sorted(payload.get("rates", {}).items()):
            for quote, rate in quotes.items():
                rows.append({
                    "rate_date": rate_date,
                    "base_currency": base,
                    "quote_currency": quote,
                    "rate": rate,
                    "provider": f"{cfg['provider']} (ECB reference rates)",
                    "fetched_at": fetched_at,
                })
    return rows, raw


def run_fx_pipeline(conn_id: str, day: date) -> dict[str, Any]:
    full_cfg = load_config()
    cfg = full_cfg["fx"]
    rows, raw = fetch_rates(day)

    # Keep the untouched API responses (audit trail) locally and in the FX stage.
    out_dir = DATA_ROOT / "landing" / "fx" / f"dt={day.isoformat()}"
    out_dir.mkdir(parents=True, exist_ok=True)
    stage = f"@{full_cfg['snowflake']['database']}.{full_cfg['snowflake']['fx_stage']}/dt={day.isoformat()}/"
    files = []
    for base, payload in raw:
        path = out_dir / f"fx_{base}_{cfg['quote']}_{day:%Y%m%d}.json"
        path.write_text(json.dumps(payload, indent=1))
        files.append(path)
    h = hook(conn_id)
    for path in files:
        h.run(f"PUT 'file://{path}' {stage} AUTO_COMPRESS = TRUE OVERWRITE = TRUE")

    @dlt.resource(name=cfg["landing_table"], write_disposition="append",
                  columns={"rate_date": {"data_type": "date"}, "rate": {"data_type": "double"}})
    def fx_rates():
        yield rows

    pipeline = dlt.pipeline(
        pipeline_name="fx_rates_to_snowflake",
        destination=dlt.destinations.snowflake(credentials=dlt_snowflake_credentials()),
        dataset_name=cfg["landing_dataset"],
        pipelines_dir=PIPELINES_DIR,
    )
    info = pipeline.run(fx_rates())
    return {
        "rows": len(rows),
        "dates": sorted({r["rate_date"] for r in rows}),
        "raw_files": [p.name for p in files],
        "load_ids": list(info.loads_ids),
    }
