"""Offline tests for the finance export SQL and manifest helpers."""

from __future__ import annotations

from datetime import date

from ingestion import finance_export as fe

DAY = date(2026, 12, 4)


def test_copy_sql_is_rerun_safe_single_csv_with_header():
    sql = fe.build_copy_sql(DAY)
    target = "@DEALER_PROD.EXPORT.STG_FINANCE/finance/dt=2026-12-04/daily_dealer_revenue_20261204.csv"
    assert sql.startswith(f"COPY INTO {target}")
    for clause in ("HEADER = TRUE", "SINGLE = TRUE", "OVERWRITE = TRUE", "EXPORT.FF_CSV_EXPORT"):
        assert clause in sql


def test_feed_query_selects_one_day_in_stable_order():
    q = fe.feed_query(DAY)
    assert "WHERE a.revenue_date = '2026-12-04'::DATE" in q
    assert q.rstrip().endswith("ORDER BY a.dealer_code")
    for col in fe.COLUMNS:
        assert col in q


def test_sha256_matches_hashlib(tmp_path):
    import hashlib

    f = tmp_path / "x.csv"
    f.write_bytes(b"a,b\n1,2\n")
    assert fe.sha256(f) == hashlib.sha256(b"a,b\n1,2\n").hexdigest()
