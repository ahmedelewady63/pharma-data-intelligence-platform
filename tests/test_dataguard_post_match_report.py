"""Tests for the file-based post-match runner, the quality report and the new CLI commands."""

from __future__ import annotations

import csv

import pytest

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

from dataguard.cli import main  # noqa: E402
from dataguard.post_match_file import post_match_rows  # noqa: E402
from dataguard.quality_report import build_report  # noqa: E402


def _write_match_csv(path):
    rows = [
        {"RXCUI": "1", "match_method": "exact"},
        {"RXCUI": "2", "match_method": "exact"},
        {"RXCUI": "3", "match_method": "fuzzy"},
        {"RXCUI": "", "match_method": "unmatched"},
    ]
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=["RXCUI", "match_method"])
        w.writeheader()
        w.writerows(rows)


def _by_metric(rows):
    return {r["metric"]: r for r in rows}


def test_match_rate_csv_and_parquet_agree(tmp_path):
    csv_path = tmp_path / "m.csv"
    _write_match_csv(csv_path)
    pq = tmp_path / "m.parquet"
    duckdb.sql(
        f"COPY (SELECT * FROM read_csv('{csv_path.as_posix()}', all_varchar=true, "
        f"nullstr='NULL_NEVER')) TO '{pq.as_posix()}' (FORMAT parquet)"
    )
    a = _by_metric(post_match_rows(csv_path))
    b = _by_metric(post_match_rows(pq))
    assert a["match_drug.match_rate"]["numerator"] == 3
    assert a["match_drug.match_rate"]["denominator"] == 4
    assert a["match_drug.match_rate"]["value"] == 0.75
    assert a["match_drug.method.exact"]["numerator"] == 2
    assert {k: v["numerator"] for k, v in a.items()} == {k: v["numerator"] for k, v in b.items()}


def test_null_rxcui_counts_as_unmatched(tmp_path):
    pq = tmp_path / "m.parquet"
    duckdb.sql(
        "COPY (SELECT * FROM (VALUES (CAST(NULL AS VARCHAR), 'x'), ('5', 'y')) "
        f"t(RXCUI, match_method)) TO '{pq.as_posix()}' (FORMAT parquet)"
    )
    rows = _by_metric(post_match_rows(pq))
    assert rows["match_drug.match_rate"]["numerator"] == 1


def test_dim_drug_unknown_rate_only_when_given(tmp_path):
    csv_path = tmp_path / "m.csv"
    _write_match_csv(csv_path)
    assert "dim_drug.unknown_rate" not in _by_metric(post_match_rows(csv_path))
    dim = tmp_path / "d.csv"
    dim.write_text("rxnorm_key,name\n-1,Unknown\n10,a\n11,b\n12,c\n", encoding="utf-8")
    rows = _by_metric(post_match_rows(csv_path, dim))
    assert rows["dim_drug.unknown_rate"]["numerator"] == 1
    assert rows["dim_drug.unknown_rate"]["denominator"] == 4


def test_missing_columns_and_no_input_are_errors(tmp_path):
    bad = tmp_path / "bad.csv"
    bad.write_text("a,b\n1,2\n", encoding="utf-8")
    with pytest.raises(ValueError):
        post_match_rows(bad)
    with pytest.raises(ValueError):
        post_match_rows()


def test_cli_validate_parquet_reference_post_match_report(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    demo = tmp_path / "stg_faers_demo.parquet"
    drug = tmp_path / "stg_faers_drug.parquet"
    duckdb.sql(
        "COPY (SELECT * FROM (VALUES ('1','F'),('2','M')) t(primaryid, sex)) "
        f"TO '{demo.as_posix()}' (FORMAT parquet)"
    )
    duckdb.sql(
        "COPY (SELECT * FROM (VALUES ('1',1,'PS','a'),('2',1,'PS','b'),"
        "('9',1,'PS','c'),('1',1,'PS','dup')) t(primaryid, drug_seq, role_cod, drugname)) "
        f"TO '{drug.as_posix()}' (FORMAT parquet)"
    )
    rc = main(
        [
            "validate",
            str(drug),
            "--source",
            "stg_faers_drug",
            "--run-id",
            "t1",
            "--reference",
            f"stg_faers_demo.primaryid={demo}",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "engine: duckdb" in out
    assert "REJECTED: 2" in out  # orphan primaryid 9 + duplicate key (1,1)

    m = tmp_path / "m.csv"
    _write_match_csv(m)
    assert main(["post-match", "--match-drug", str(m), "--run-id", "t1"]) == 0
    assert main(["report", "--name", "r1"]) == 0
    report = next((tmp_path / "data").rglob("r1.md")).read_text(encoding="utf-8")
    assert "stg_faers_drug" in report and "match_drug.match_rate" in report
    assert main(["report", "--name", "r1"]) != 0  # refuses to overwrite


def test_report_without_outputs_is_clear_error(tmp_path):
    with pytest.raises(ValueError):
        build_report(tmp_path)
