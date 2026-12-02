"""Tests that need duckdb and pyarrow (requirements/dataguard.txt).

They are skipped, not failed, where those packages are missing. CI installs only
requirements-dev.txt today, so adding `pip install -r requirements/dataguard.txt` to
.github/workflows/ci.yml is an owner decision (see dataguard/README.md).
"""

import csv
import json

import pytest

pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

import pyarrow.parquet as pq  # noqa: E402

from dataguard.cli import main  # noqa: E402
from dataguard.duckdb_profile import profile_file, profile_rows, value_counts  # noqa: E402
from dataguard.engine import RuleDataGuard  # noqa: E402
from dataguard.parquet_out import TABLES, default_out_dir, write_parquet_outputs  # noqa: E402


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def nadac(**changes):
    row = {
        "ndc": "00093015001",
        "nadac_per_unit": "0.5",
        "effective_date": "2024-01-03",
        "as_of_date": "2024-01-10",
        "pricing_unit": "EA",
        "otc": "N",
        "pharmacy_type_indicator": "C/I",
    }
    row.update(changes)
    return row


def test_duckdb_profile_counts_and_leading_zeros(tmp_path):
    path = tmp_path / "n.csv"
    write_csv(path, [nadac(), nadac(), nadac(ndc="123", pharmacy_type_indicator="")])
    report = profile_file(path, ["ndc", "effective_date"])
    assert report["rows"] == 3
    assert (
        report["columns"]["ndc"]["min"] == "00093015001" or report["columns"]["ndc"]["min"] == "123"
    )
    assert "00093015001" in [v for v, _ in report["columns"]["ndc"]["top_values"]]
    col = report["columns"]["pharmacy_type_indicator"]
    assert (col["missing"], col["distinct"]) == (1, 1)
    assert report["duplicates"] == {"key": ["ndc", "effective_date"], "extra_rows": 1}
    assert value_counts(path, "pharmacy_type_indicator")[0] == ("C/I", 2)


def test_duckdb_profile_errors_and_odd_column_names(tmp_path):
    path = tmp_path / "n.csv"
    write_csv(path, [{'we"ird col': "a"}, {'we"ird col': "a"}])
    assert profile_file(path)["duplicates"]["extra_rows"] == 1
    with pytest.raises(ValueError, match="unknown key"):
        profile_file(path, ["nope"])
    with pytest.raises(FileNotFoundError):
        profile_file(tmp_path / "missing.csv")
    with pytest.raises(ValueError, match="unsupported"):
        (tmp_path / "x.json").write_text("{}")
        profile_file(tmp_path / "x.json")


def test_profile_rows_shape(tmp_path):
    path = tmp_path / "n.csv"
    write_csv(path, [nadac()])
    rows = profile_rows(profile_file(path), "stg_nadac", "run-1")
    assert {r["column_name"] for r in rows} >= {"ndc", "otc"}
    assert json.loads(rows[0]["top_values"])


def test_parquet_outputs_one_file_per_run_and_source(tmp_path):
    records = [
        nadac(),
        nadac(ndc="123", effective_date="2024-01-04"),
        nadac(pharmacy_type_indicator="Z", effective_date="2024-01-05"),
    ]
    report = RuleDataGuard().validate_table(
        records, "stg_nadac", run_id="run-1"
    )
    paths = write_parquet_outputs(report, records, tmp_path)
    assert set(paths) == {
        "rejected_records",
        "needs_review_records",
        "incident_log",
        "quality_metrics",
        "quality_summary",
    }
    assert paths["rejected_records"].name == "run-1__stg_nadac.parquet"
    assert paths["rejected_records"].parent.name == "rejected_records"
    rejected = pq.read_table(paths["rejected_records"]).to_pylist()
    assert len(rejected) == 1
    assert rejected[0]["rule_ids"] == ["stg_nadac.ndc.digits11"]
    assert json.loads(rejected[0]["original_record"])["ndc"] == "123"
    assert pq.read_table(paths["needs_review_records"]).num_rows == 1
    summary = pq.read_table(paths["quality_summary"]).to_pylist()[0]
    assert (summary["rows"], summary["accepted"], summary["rejected"]) == (3, 1, 1)
    with pytest.raises(FileExistsError):
        write_parquet_outputs(report, records, tmp_path)


def test_empty_problem_tables_still_have_the_schema(tmp_path):
    records = [nadac()]
    report = RuleDataGuard().validate_table(records, "stg_nadac", run_id="run-2")
    paths = write_parquet_outputs(report, records, tmp_path)
    table = pq.read_table(paths["rejected_records"])
    assert table.num_rows == 0 and "original_record" in table.column_names


def test_default_dir_follows_data_dir(monkeypatch, tmp_path):
    monkeypatch.setenv("DATA_DIR", str(tmp_path))
    assert default_out_dir() == tmp_path / "processed" / "dataguard"
    assert "profiling_reports" in TABLES


def test_cli_profile_validate_observe_to_data_dir(monkeypatch, tmp_path, capsys):
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "d"))
    source = tmp_path / "nadac.csv"
    write_csv(source, [nadac(), nadac(ndc="123")])
    assert main(["profile", str(source), "--source", "stg_nadac", "--run-id", "r1"]) == 0
    assert main(["validate", str(source), "--source", "stg_nadac", "--run-id", "r1"]) == 0
    base = tmp_path / "d" / "processed" / "dataguard"
    assert (base / "profiling_reports" / "r1__stg_nadac.parquet").exists()
    assert (base / "rejected_records" / "r1__stg_nadac.parquet").exists()
    assert "REJECTED: 1" in capsys.readouterr().out

    drug = tmp_path / "drug.csv"
    reac = tmp_path / "reac.csv"
    write_csv(drug, [{"primaryid": "1", "prod_ai": "A;B", "drugname": "X/Y"}])
    write_csv(reac, [{"primaryid": "1", "pt": "p"}])
    args = ["observe", "--drug", str(drug), "--reac", str(reac), "--separator", ";"]
    assert main([*args, "--run-id", "r1"]) == 0
    assert (base / "quality_observations" / "r1__faers_nadac_observations.parquet").exists()
    assert main(["observe", "--run-id", "r2"]) == 1
