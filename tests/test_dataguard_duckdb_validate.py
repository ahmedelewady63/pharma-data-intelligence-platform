"""The DuckDB validator must give the same decisions as the Python engine, row by row."""

import csv
import json
import random

import pytest

duckdb = pytest.importorskip("duckdb")
pytest.importorskip("pyarrow")

from dataguard.duckdb_validate import validate_file  # noqa: E402
from dataguard.engine import RuleDataGuard  # noqa: E402

NADAC_COLS = [
    "ndc",
    "ndc_description",
    "nadac_per_unit",
    "effective_date",
    "pricing_unit",
    "pharmacy_type_indicator",
    "otc",
    "explanation_code",
    "classification_for_rate_setting",
    "corresponding_generic_drug_nadac_per_unit",
    "corresponding_generic_drug_effective_date",
    "as_of_date",
]


def nadac_rows():
    rnd = random.Random(7)
    rows = []
    for _ in range(300):
        row = {
            "ndc": f"{rnd.randrange(10**10, 10**11):011d}",
            "ndc_description": "DRUG",
            "nadac_per_unit": str(round(rnd.uniform(0.01, 9), 4)),
            "effective_date": "2024-01-03",
            "pricing_unit": rnd.choice(["EA", "ML", "GM"]),
            "pharmacy_type_indicator": "C/I",
            "otc": rnd.choice(["Y", "N"]),
            "explanation_code": "1",
            "classification_for_rate_setting": "G",
            "corresponding_generic_drug_nadac_per_unit": "",
            "corresponding_generic_drug_effective_date": "",
            "as_of_date": "2024-01-10",
        }
        rows.append(row)
    bad = [
        {"ndc": "123"},  # regex
        {"ndc": ""},  # not_null
        {"nadac_per_unit": "-1"},
        {"nadac_per_unit": "0"},
        {"nadac_per_unit": "abc"},
        {"nadac_per_unit": "nan"},
        {"nadac_per_unit": "  "},  # blank
        {"pricing_unit": "KG"},
        {"pricing_unit": ""},  # missing is skipped by set_in
        {"otc": "maybe"},
        {"effective_date": "1/5/2024"},  # M/D/YYYY is valid
        {"effective_date": "2024-13-45"},  # invalid date
        {"effective_date": "2024-02-01", "as_of_date": "2024-01-10"},  # date_order
        {"effective_date": "2024-01-10", "as_of_date": "2024-01-10"},  # equal is fine
        {"effective_date": "garbage", "as_of_date": "2024-01-10"},  # reported once, by date
        {"as_of_date": ""},
        {"ndc": "123", "nadac_per_unit": "-5", "pricing_unit": "KG"},  # several errors
    ]
    for k, change in enumerate(bad):
        row = dict(rows[k])
        row.update(change)
        rows.append(row)
    rows.append(dict(rows[0]))  # exact duplicate of the first row: key repeated
    rows.append(dict(rows[1], nadac_per_unit="2"))  # same key, other value
    return rows


def write_csv(path, rows, columns):
    with open(path, "w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)


def engine_view(guard, rows, source, **kwargs):
    report = guard.validate_table(rows, source, **kwargs)
    return report, [
        (r.status.value, r.quality_score, tuple(sorted(i.rule_id for i in r.issues)), r.record_id)
        for r in report.results
    ]


def duck_view(report, total):
    con = duckdb.connect()
    out = {}
    for table in ("rejected_records", "needs_review_records"):
        for row in con.execute(
            f"SELECT row_index, status, quality_score, list_sort(rule_ids), record_id "
            f"FROM read_parquet('{report.paths[table]}')"
        ).fetchall():
            out[row[0]] = (row[1], row[2], tuple(row[3]), row[4])
    return out


def assert_same(engine, duck, total):
    for index, (status, score, rules, rid) in enumerate(engine):
        if status == "ACCEPTED":
            assert index not in duck, index
        else:
            assert duck[index] == (status, score, rules, rid), index
    assert set(duck) == {i for i, e in enumerate(engine) if e[0] != "ACCEPTED"}


@pytest.mark.parametrize("fmt", ["csv", "parquet"])
def test_nadac_parity_with_engine(tmp_path, fmt):
    rows = nadac_rows()
    src = tmp_path / "nadac.csv"
    write_csv(src, rows, NADAC_COLS)
    if fmt == "parquet":
        pq = tmp_path / "nadac.parquet"
        duckdb.sql(
            f"COPY (SELECT * FROM read_csv('{src}', header=true, all_varchar=true, nullstr='__x__')) "  # noqa: E501
            f"TO '{pq}' (FORMAT PARQUET)"
        )
        src = pq
    guard = RuleDataGuard()
    report, engine = engine_view(guard, rows, "stg_nadac")
    duck = validate_file(src, "stg_nadac", out_dir=tmp_path / "out", run_id="t1")
    assert (duck.accepted, duck.needs_review, duck.rejected) == (
        report.status_counts["ACCEPTED"],
        report.status_counts["NEEDS_REVIEW"],
        report.status_counts["REJECTED"],
    )
    assert duck.score == report.score
    for rule_id, stats in report.rule_stats.items():
        got = duck.rule_stats[rule_id]
        assert (got.checked, got.failed, got.not_applicable) == (
            stats.checked,
            stats.failed,
            stats.not_applicable,
        ), rule_id
    assert set(duck.rule_stats) == set(report.rule_stats)
    assert duck.skipped_reasons.keys() == report.skipped_reasons.keys()
    assert duck.proposed_off == report.proposed_off
    assert_same(engine, duck_view(duck, len(rows)), len(rows))
    assert sum(1 for e in engine if e[0] == "REJECTED") > 10


def test_warning_rules_give_needs_review(tmp_path):
    cols = ["primaryid", "drug_seq", "role_cod"]
    rows = [
        {"primaryid": "1", "drug_seq": "1", "role_cod": "PS"},
        {"primaryid": "1", "drug_seq": "2", "role_cod": "DN"},  # warning only
        {"primaryid": "2", "drug_seq": "1", "role_cod": ""},
        {"primaryid": "9", "drug_seq": "1", "role_cod": "PS"},  # not in demo: error
        {"primaryid": "9", "drug_seq": "1", "role_cod": "DN"},  # duplicate key too
        {"primaryid": "", "drug_seq": "1", "role_cod": "PS"},
    ]
    src = tmp_path / "drug.csv"
    write_csv(src, rows, cols)
    demo = tmp_path / "demo.csv"
    write_csv(demo, [{"primaryid": "1"}, {"primaryid": "2"}], ["primaryid"])
    ref = {"stg_faers_demo.primaryid": ["1", "2"]}
    guard = RuleDataGuard(thresholds={"stg_faers_drug.primaryid.group_size": 1})
    report, engine = engine_view(guard, rows, "stg_faers_drug", references=ref)
    duck = validate_file(
        src,
        "stg_faers_drug",
        thresholds={"stg_faers_drug.primaryid.group_size": 1},
        references={"stg_faers_demo.primaryid": demo},
        out_dir=tmp_path / "out",
        run_id="t2",
    )
    assert duck.score == report.score
    assert (duck.accepted, duck.needs_review, duck.rejected) == (
        report.status_counts["ACCEPTED"],
        report.status_counts["NEEDS_REVIEW"],
        report.status_counts["REJECTED"],
    )
    assert report.status_counts["NEEDS_REVIEW"] >= 1 and report.status_counts["REJECTED"] >= 1
    assert_same(engine, duck_view(duck, len(rows)), len(rows))


def test_reference_skip_is_reported_and_group_size_runs_by_default(tmp_path):
    rows = [{"primaryid": "1", "drug_seq": "1", "role_cod": "PS"}]
    src = tmp_path / "d.csv"
    write_csv(src, rows, ["primaryid", "drug_seq", "role_cod"])
    duck = validate_file(src, "stg_faers_drug", out_dir=tmp_path / "o", run_id="t3")
    assert "stg_faers_drug.primaryid.group_size" not in duck.skipped_reasons
    assert "stg_faers_drug.primaryid.in_demo" in duck.skipped_reasons
    assert duck.accepted == 1


def test_reference_exclusion_uses_rejected_parent_row_index(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    source = tmp_path / "drug.parquet"
    demo = tmp_path / "demo.parquet"
    excluded = tmp_path / "demo_rejected.parquet"
    pq.write_table(
        pa.table({"primaryid": ["good", "bad"], "drug_seq": [1, 1], "role_cod": ["PS", "PS"]}),
        source,
    )
    pq.write_table(pa.table({"primaryid": ["good", "bad"]}), demo)
    pq.write_table(pa.table({"row_index": [1]}), excluded)
    report = validate_file(
        source,
        "stg_faers_drug",
        references={"stg_faers_demo.primaryid": demo},
        reference_exclusions={"stg_faers_demo.primaryid": excluded},
        out_dir=tmp_path / "excluded-out",
        run_id="excluded",
    )
    assert (report.accepted, report.rejected) == (1, 1)


def test_date_range_marks_out_of_bounds_and_keeps_missing_nullable(tmp_path):
    import datetime as dt

    import pyarrow as pa
    import pyarrow.parquet as pq

    source = tmp_path / "demo_dates.parquet"
    rows = [
        {
            "primaryid": "old",
            "caseid": "1",
            "caseversion": 1,
            "fda_dt": dt.date(2020, 1, 1),
            "event_dt": dt.date(1899, 1, 1),
        },
        {
            "primaryid": "future",
            "caseid": "2",
            "caseversion": 1,
            "fda_dt": dt.date(2020, 1, 1),
            "event_dt": dt.date(2027, 1, 1),
        },
        {
            "primaryid": "missing",
            "caseid": "3",
            "caseversion": 1,
            "fda_dt": dt.date(2020, 1, 1),
            "event_dt": None,
        },
    ]
    pq.write_table(pa.Table.from_pylist(rows), source)
    report = validate_file(
        source,
        "stg_faers_demo",
        out_dir=tmp_path / "date-out",
        run_id="date-range",
    )
    assert (report.rejected, report.accepted) == (2, 1)
    rejected_rows = duckdb.sql(
        "SELECT row_index FROM read_parquet(?) ORDER BY row_index",
        params=[str(report.paths["rejected_records"])],
    ).fetchall()
    assert rejected_rows == [(0,), (1,)]


def test_output_tables_and_refuse_to_overwrite(tmp_path):
    rows = nadac_rows()
    src = tmp_path / "n.csv"
    write_csv(src, rows, NADAC_COLS)
    duck = validate_file(src, "stg_nadac", out_dir=tmp_path / "o", run_id="t4")
    con = duckdb.connect()
    cols = [
        r[0]
        for r in con.execute(
            f"DESCRIBE SELECT * FROM read_parquet('{duck.paths['rejected_records']}')"
        ).fetchall()
    ]
    assert cols == [
        "run_id", "source", "timestamp", "row_index", "record_id", "status",
        "quality_score", "rule_ids", "reasons", "original_record",
    ]  # fmt: skip
    first = con.execute(
        f"SELECT original_record FROM read_parquet('{duck.paths['rejected_records']}') LIMIT 1"
    ).fetchone()[0]
    assert isinstance(json.loads(first), dict)  # the original row is kept
    n = con.execute(
        f"SELECT count(*) FROM read_parquet('{duck.paths['incident_log']}')"
    ).fetchone()[0]
    assert n > 0
    with pytest.raises(FileExistsError):
        validate_file(src, "stg_nadac", out_dir=tmp_path / "o", run_id="t4")


def test_unknown_source_is_an_error(tmp_path):
    src = tmp_path / "x.csv"
    write_csv(src, [{"a": "1"}], ["a"])
    with pytest.raises(ValueError):
        validate_file(src, "no_such_source", out_dir=tmp_path / "o")


def test_typed_parquet_with_nulls_matches_engine(tmp_path):
    import datetime as dt

    import pyarrow as pa
    import pyarrow.parquet as pq

    rows = [
        {
            "primaryid": "1",
            "caseid": "10",
            "caseversion": 1,
            "event_dt": dt.date(2020, 1, 1),
            "fda_dt": dt.date(2020, 2, 1),
            "age": 40.0,
            "age_cod": "YR",
            "sex": "F",
        },
        {
            "primaryid": "2",
            "caseid": "11",
            "caseversion": 1,
            "event_dt": None,
            "fda_dt": dt.date(2020, 2, 1),
            "age": 121.0,
            "age_cod": "YR",
            "sex": "M",
        },
        {
            "primaryid": "3",
            "caseid": None,
            "caseversion": None,
            "event_dt": None,
            "fda_dt": None,
            "age": None,
            "age_cod": None,
            "sex": None,
        },
        {
            "primaryid": "4",
            "caseid": "12",
            "caseversion": 2,
            "event_dt": dt.date(2020, 1, 1),
            "fda_dt": dt.date(2020, 2, 1),
            "age": -1.0,
            "age_cod": "YR",
            "sex": "P",
        },
        {
            "primaryid": "4",
            "caseid": "13",
            "caseversion": 2,
            "event_dt": dt.date(2020, 1, 1),
            "fda_dt": dt.date(2020, 2, 1),
            "age": 5.0,
            "age_cod": "YR",
            "sex": "UNK",
        },
    ]
    cols = list(rows[0])
    table = pa.table({c: [r[c] for r in rows] for c in cols})
    src = tmp_path / "demo.parquet"
    pq.write_table(table, src)
    guard = RuleDataGuard()
    report, engine = engine_view(guard, rows, "stg_faers_demo")
    duck = validate_file(src, "stg_faers_demo", out_dir=tmp_path / "o", run_id="t5")
    assert duck.score == report.score
    assert (duck.accepted, duck.needs_review, duck.rejected) == (
        report.status_counts["ACCEPTED"],
        report.status_counts["NEEDS_REVIEW"],
        report.status_counts["REJECTED"],
    )
    for rule_id, stats in report.rule_stats.items():
        got = duck.rule_stats[rule_id]
        assert (got.checked, got.failed) == (stats.checked, stats.failed), rule_id
    assert_same(engine, duck_view(duck, len(rows)), len(rows))
    assert report.status_counts["REJECTED"] >= 2
