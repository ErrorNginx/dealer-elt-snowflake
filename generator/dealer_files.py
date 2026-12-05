"""Write the daily HQ master files and dealer parts-sales files.

Each dealer delivers the same logical data in its own format (csv / xlsx / json /
parquet), with its own column names and timestamp format (config/sources.yaml).
Controlled, labelled data-quality issues are injected into dealer sales files.
"""

from __future__ import annotations

import csv
import json
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd

from generator import master
from generator.config import DATA_ROOT, dealer_sources, file_name, landing_dir, load_config, start_date

PAYMENT_METHODS = ["CASH", "DEBIT", "CREDIT_CARD", "TRANSFER", "QRIS"]


# --------------------------------------------------------------------------- writers
def _rename(rows: list[dict], field_map: dict[str, str]) -> list[dict]:
    return [{field_map[k]: row.get(k) for k in field_map} for row in rows]


def write_rows(rows: list[dict], src: dict[str, Any], day: date) -> Path:
    """Write rows (keyed by target column) in the feed's format and column names."""
    out_dir = landing_dir(src, day)
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / file_name(src, day)
    renamed = _rename(rows, src["field_map"])
    columns = list(src["field_map"].values())
    fmt = src["format"]
    if fmt == "csv":
        with open(path, "w", newline="", encoding="utf-8") as fh:
            writer = csv.writer(fh)
            writer.writerow(columns)
            for r in renamed:
                writer.writerow(["" if r[c] is None else r[c] for c in columns])
    elif fmt == "json":
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(renamed, fh, ensure_ascii=False, indent=1)
    elif fmt in ("parquet", "xlsx"):
        # All values as strings: dealers send text, the bronze layer stays raw.
        df = pd.DataFrame(renamed, columns=columns).astype("string")
        if fmt == "parquet":
            df.to_parquet(path, index=False)
        else:
            df.to_excel(path, index=False, sheet_name="penjualan")
    else:
        raise ValueError(f"Unsupported format: {fmt}")
    return path


# --------------------------------------------------------------------------- sales
def _clean_sales(cfg: dict, src: dict, day: date, catalog: list[dict]) -> list[dict]:
    seed, scale = cfg["business"]["seed"], cfg["business"]["scale"]
    code = src["dealer"]["code"]
    rng = master.rng_for(seed, "sales", code, day)
    customer_ids = master.customer_ids_up_to(scale, start_date(cfg), day)
    target_lines = max(5, int(src.get("daily_lines", 30) * scale))
    rows: list[dict] = []
    invoice = 0
    while len(rows) < target_lines:
        invoice += 1
        sold = master.wib(day, rng.randint(8, 20), rng.randint(0, 59), rng.randint(0, 59))
        customer = str(rng.choice(customer_ids)) if rng.random() < 0.7 else None
        payment = rng.choice(PAYMENT_METHODS)
        for line in range(1, rng.randint(1, 4) + 1):
            part = rng.choice(catalog)
            rows.append(
                {
                    "invoice_no": f"{code}-{day:%Y%m%d}-{invoice:04d}",
                    "line_no": line,
                    "sold_at": sold,
                    "dealer_code": code,
                    "part_no": part["part_no"],
                    "qty": rng.randint(1, 6),
                    "unit_price": part["unit_price"],
                    "currency": part["currency"],
                    "customer_ref": customer,
                    "payment_method": payment,
                }
            )
    return rows[:target_lines]


def _inject_dirty(cfg: dict, src: dict, day: date, rows: list[dict]) -> tuple[list[dict], list[dict]]:
    """Apply controlled issues; return (rows with formatted timestamps, labels)."""
    dq = cfg["dirty_data"]
    rng = master.rng_for(cfg["business"]["seed"], "dirty", src["name"], day)
    labels: list[dict] = []

    def label(row: dict, issue: str) -> None:
        labels.append({"source": src["name"], "invoice_no": row["invoice_no"],
                       "line_no": row["line_no"], "issue": issue})

    out = []
    for row in rows:
        row = dict(row)
        if rng.random() < dq["alt_timestamp_rate"]:
            row["sold_at"] = row["sold_at"].strftime(dq["alt_timestamp_format"])
            label(row, "timestamp_format")
        else:
            row["sold_at"] = row["sold_at"].strftime(src["timestamp_format"])
        if rng.random() < dq["dealer_code_case_rate"]:
            row["dealer_code"] = rng.choice([row["dealer_code"].lower(), row["dealer_code"].title()])
            label(row, "dealer_code_case")
        if rng.random() < dq["null_qty_rate"]:
            row["qty"] = None
            label(row, "null_qty")
        out.append(row)
        if rng.random() < dq["duplicate_rate"]:
            out.append(dict(row))
            label(row, "duplicate")
    return out, labels


# --------------------------------------------------------------------------- entry point
def generate_files(day: date, cfg: dict | None = None) -> dict[str, Any]:
    """Write all HQ + dealer files for one business day. Deterministic per day."""
    cfg = cfg or load_config()
    seed, scale = cfg["business"]["seed"], cfg["business"]["scale"]
    catalog = master.parts_catalog(seed, scale, start_date(cfg), day)
    summary: dict[str, Any] = {"business_date": day.isoformat(), "files": {}, "labels": 0}
    all_labels: list[dict] = []

    for src in cfg["file_sources"]:
        if src["entity"] == "dealers":
            rows = master.dealers(dealer_sources(cfg))
        elif src["entity"] == "parts_catalog":
            rows = catalog
        elif src["entity"] == "parts_sales":
            rows, labels = _inject_dirty(cfg, src, day, _clean_sales(cfg, src, day, catalog))
            all_labels.extend(labels)
        else:
            raise ValueError(f"Unknown entity {src['entity']}")
        path = write_rows(rows, src, day)
        summary["files"][src["name"]] = {"path": str(path.relative_to(DATA_ROOT)), "rows": len(rows)}

    label_dir = DATA_ROOT / "labels" / f"dt={day.isoformat()}"
    label_dir.mkdir(parents=True, exist_ok=True)
    with open(label_dir / "dirty_labels.json", "w", encoding="utf-8") as fh:
        json.dump(all_labels, fh, indent=1)
    summary["labels"] = len(all_labels)
    return summary
