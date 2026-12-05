"""Offline tests for the synthetic data generator and the config-driven COPY builder."""

from __future__ import annotations

import json
from datetime import date

import pandas as pd
import pytest

from generator import master
from generator.config import file_source, load_config, start_date

DAY = date(2026, 12, 2)


@pytest.fixture()
def data_root(tmp_path, monkeypatch):
    import generator.config as gc
    import generator.dealer_files as df

    monkeypatch.setattr(gc, "DATA_ROOT", tmp_path)
    monkeypatch.setattr(df, "DATA_ROOT", tmp_path)
    return tmp_path


def _gen(root):
    from generator.dealer_files import generate_files

    return generate_files(DAY)


def test_generation_is_deterministic(data_root, tmp_path_factory, monkeypatch):
    first = _gen(data_root)
    csv_a = (data_root / first["files"]["dealer_jkt01"]["path"]).read_bytes()
    json_a = (data_root / first["files"]["dealer_bdg01"]["path"]).read_bytes()
    second = _gen(data_root)
    assert first == second
    assert csv_a == (data_root / second["files"]["dealer_jkt01"]["path"]).read_bytes()
    assert json_a == (data_root / second["files"]["dealer_bdg01"]["path"]).read_bytes()


def test_every_feed_written_with_configured_columns(data_root):
    summary = _gen(data_root)
    cfg = load_config()
    for src in cfg["file_sources"]:
        path = data_root / summary["files"][src["name"]]["path"]
        reader = {"csv": pd.read_csv, "json": pd.read_json, "parquet": pd.read_parquet,
                  "xlsx": pd.read_excel}[src["format"]]
        df = reader(path)
        assert list(df.columns) == list(src["field_map"].values()), src["name"]
        assert len(df) == summary["files"][src["name"]]["rows"]


def test_dirty_data_is_labelled(data_root):
    _gen(data_root)
    labels = json.loads((data_root / "labels" / f"dt={DAY}" / "dirty_labels.json").read_text())
    issues = {lbl["issue"] for lbl in labels}
    assert issues <= {"duplicate", "null_qty", "dealer_code_case", "timestamp_format"}
    assert labels, "expected some injected issues"


def test_price_changes_are_reproducible():
    cfg = load_config()
    seed, scale = cfg["business"]["seed"], cfg["business"]["scale"]
    day1 = master.parts_catalog(seed, scale, start_date(cfg), date(2026, 12, 1))
    day3 = master.parts_catalog(seed, scale, start_date(cfg), date(2026, 12, 3))
    assert day3 == master.parts_catalog(seed, scale, start_date(cfg), date(2026, 12, 3))
    changed = [a for a, b in zip(day1, day3, strict=True) if a["unit_price"] != b["unit_price"]]
    assert changed and all(b["effective_date"] > "2026-12-01" for a, b in zip(day1, day3, strict=True)
                           if a["unit_price"] != b["unit_price"])


def test_copy_sql_csv_uses_positions_in_file_order():
    from ingestion.file_loader import build_copy_sql

    sql = build_copy_sql(file_source("dealer_dps01"), DAY)
    # DPS01 file order: tanggal(sold_at)=1, no_faktur(invoice_no)=2, ...
    select = sql.split("SELECT", 1)[1]
    assert select.strip().startswith("$2,")          # invoice_no is column 2
    assert "FORCE = TRUE" in sql and "LANDING.FF_CSV'" in sql
    assert "/dealers/DPS01/dt=2026-12-02/" in sql


def test_copy_sql_semi_structured_uses_keys():
    from ingestion.file_loader import build_copy_sql

    sql = build_copy_sql(file_source("dealer_sby01"), DAY)
    assert '$1:"Invoice No"::VARCHAR' in sql
    assert "LANDING.FF_PARQUET" in sql  # xlsx is converted to parquet
    assert "METADATA$FILENAME" in sql and "METADATA$FILE_ROW_NUMBER" in sql
