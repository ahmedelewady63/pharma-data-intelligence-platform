"""Profiling a typed Parquet file with numeric and date columns must write its report.

Found on the real staging data: stg_nadac and stg_eg_product crashed with an Arrow type error
because min/max of numeric columns were floats but the report column is text.
"""

from __future__ import annotations

import pytest

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

from dataguard.cli import main  # noqa: E402


def test_profile_numeric_parquet_writes_report(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    pq = tmp_path / "stg_nadac.parquet"
    duckdb.sql(
        "COPY (SELECT * FROM (VALUES ('a', 1.5, DATE '2026-01-01'), "
        "('b', NULL, DATE '2026-02-01'), "
        "('c', 2.25, NULL)) t(ndc, nadac_per_unit, effective_date)) "
        f"TO '{pq.as_posix()}' (FORMAT parquet)"
    )
    assert main(["profile", str(pq), "--source", "stg_nadac", "--run-id", "p1"]) == 0
    out = list((tmp_path / "data").rglob("p1__stg_nadac.parquet"))
    assert len(out) == 1
    rows = duckdb.sql(
        f"SELECT column_name, min_value, max_value FROM read_parquet('{out[0].as_posix()}')"
    ).fetchall()
    by = {r[0]: r for r in rows}
    assert float(by["nadac_per_unit"][1]) == 1.5 and float(by["nadac_per_unit"][2]) == 2.25
    assert by["effective_date"][1].startswith("2026-01-01")
