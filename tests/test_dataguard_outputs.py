import csv
import json
from datetime import datetime, timezone

import pytest

from dataguard.cli import main, parse_thresholds, read_csv
from dataguard.engine import RuleDataGuard
from dataguard.outputs import FILES, METRIC_COLUMNS, write_outputs
from dataguard.post_match import match_rate, unknown_rate
from dataguard.profiling import profile_detailed

NOW = datetime(2026, 11, 24, 12, 0, tzinfo=timezone.utc)


def lines(path):
    return [json.loads(line) for line in path.read_text("utf-8").splitlines()]


def sample_rows():
    good = {
        "ndc": "00093015001",
        "nadac_per_unit": "0.5",
        "effective_date": "2024-01-03",
        "as_of_date": "2024-01-10",
        "pricing_unit": "EA",
        "otc": "N",
        "pharmacy_type_indicator": "C/I",
    }
    rejected = dict(good, ndc="123", effective_date="2024-01-04")
    review = dict(good, pharmacy_type_indicator="Z", effective_date="2024-01-05")
    return [good, rejected, review]


def test_outputs_keep_every_problem_record_with_reasons(tmp_path):
    records = sample_rows()
    report = RuleDataGuard().validate_table(
        records, "stg_nadac", run_id="run-1"
    )
    paths = write_outputs(report, records, tmp_path, now=NOW)
    rejected = lines(paths["rejected"])
    review = lines(paths["needs_review"])
    assert len(rejected) == 1 and len(review) == 1
    assert rejected[0]["original_record"] == records[1]
    assert rejected[0]["rule_ids"] == ["stg_nadac.ndc.digits11"]
    assert rejected[0]["timestamp"] == "2026-11-24T12:00:00+00:00"
    assert rejected[0]["row_index"] == 1 and rejected[0]["run_id"] == "run-1"
    assert review[0]["status"] == "NEEDS_REVIEW"
    incidents = lines(paths["incidents"])
    assert {i["rule_id"] for i in incidents} == {
        "stg_nadac.ndc.digits11",
        "stg_nadac.pharmacy_type_indicator.set_in",
    }
    summary = lines(paths["summary"])[0]
    assert (summary["rows"], summary["accepted"], summary["rejected"]) == (3, 1, 1)
    with paths["metrics"].open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert tuple(rows[0]) == METRIC_COLUMNS
    digits = next(r for r in rows if r["rule_id"] == "stg_nadac.ndc.digits11")
    assert (digits["checked"], digits["failed"], digits["pass_rate"]) == ("3", "1", "0.6667")


def test_outputs_append_across_runs_and_header_written_once(tmp_path):
    records = sample_rows()
    guard = RuleDataGuard()
    for run in ("run-1", "run-2"):
        report = guard.validate_table(records, "stg_nadac", run_id=run)
        write_outputs(report, records, tmp_path, now=NOW)
    assert len(lines(tmp_path / FILES["rejected"])) == 2
    text = (tmp_path / FILES["metrics"]).read_text("utf-8")
    assert text.count("run_id,source") == 1
    assert {r["run_id"] for r in lines(tmp_path / FILES["summary"])} == {"run-1", "run-2"}


def test_write_outputs_checks_lengths(tmp_path):
    report = RuleDataGuard().validate_table(sample_rows(), "stg_nadac")
    with pytest.raises(ValueError):
        write_outputs(report, sample_rows()[:1], tmp_path)


def test_profile_detailed_distinct_and_top_values():
    rows = [{"c": "B"}, {"c": "G"}, {"c": "G"}, {"c": ""}, {"c": None}]
    col = profile_detailed(rows)["columns"]["c"]
    assert col["distinct_count"] == 2
    assert col["top_values"] == [{"value": "G", "count": 2}, {"value": "B", "count": 1}]
    assert col["missing_count"] == 2


def test_post_match_rates():
    assert match_rate([{"RXCUI": "1"}, {"RXCUI": None}, {"RXCUI": ""}, {"RXCUI": "2"}]) == {
        "rows": 4,
        "matched": 2,
        "unmatched": 2,
        "match_rate": 0.5,
    }
    assert match_rate([])["match_rate"] is None
    out = unknown_rate([{"rxnorm_key": -1}, {"rxnorm_key": "-1"}, {"rxnorm_key": 5}, {}])
    assert (out["unknown"], out["unknown_rate"]) == (2, 0.5)


def write_csv(path, rows):
    fields = list(rows[0])
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)


def test_cli_validate_jsonl(tmp_path, capsys):
    source = tmp_path / "nadac.csv"
    write_csv(source, sample_rows())
    assert read_csv(source)[0]["ndc"] == "00093015001"  # leading zeros survive
    out = tmp_path / "out"
    args = ["validate", str(source), "--source", "stg_nadac", "--out", str(out)]
    assert main([*args, "--format", "jsonl"]) == 0
    text = capsys.readouterr().out
    assert "ACCEPTED: 1" in text and "REJECTED: 1" in text and "NEEDS_REVIEW: 1" in text
    assert (out / FILES["rejected"]).exists()


def test_cli_reports_errors_without_traceback(tmp_path, capsys):
    assert main(["validate", str(tmp_path / "missing.csv"), "--source", "stg_nadac"]) == 1
    assert "error:" in capsys.readouterr().err
    assert main(["validate", "x.csv", "--source", "s", "--threshold", "bad"]) == 1
    assert "RULE_ID=NUMBER" in capsys.readouterr().err


def test_parse_thresholds():
    assert parse_thresholds(["a.b=5", " c = 7"]) == {"a.b": 5, "c": 7}
    with pytest.raises(ValueError):
        parse_thresholds(["a=x"])
