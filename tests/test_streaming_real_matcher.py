"""Runs the pipeline with member 2's real matcher. Skipped unless `matching/` is importable."""

import json
import sqlite3

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("pyarrow")
pytest.importorskip("rapidfuzz")
pytest.importorskip("matching.engine")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from streaming.pipeline import run  # noqa: E402
from streaming.sample_events import make_event  # noqa: E402


def test_pipeline_with_real_matcher(tmp_path):
    rx = tmp_path / "rx"
    rx.mkdir()
    pq.write_table(
        pa.table(
            {
                "RXCUI": ["161"],
                "SAB": ["RXNORM"],
                "TTY": ["IN"],
                "STR": ["Acetaminophen"],
                "SUPPRESS": ["N"],
            }
        ),
        rx / "stg_rxnorm_concept.parquet",
    )
    inp = tmp_path / "in"
    inp.mkdir()
    lines = [
        make_event("100-1", "100", 1, "Tylenol", prod_ai="Acetaminophen"),
        make_event("101-1", "101", 1, "Unknownium", prod_ai=None),
    ]
    (inp / "e.jsonl").write_text("\n".join(json.dumps(x) for x in lines) + "\n")

    sink = run(
        tmp_path / "ck", tmp_path / "o.db", components="real-matcher", once=True,
        input_dir=inp, rxnorm_dir=rx,
    )  # fmt: skip
    with sqlite3.connect(sink.path) as con:
        rows = {r[0]: r[1:] for r in con.execute(
            "SELECT event_id, match_status, matched_drug_id FROM processed")}  # fmt: skip
    assert rows["100-1"] == ("MATCHED", "161")
    assert rows["101-1"][0] == "UNMATCHED"


def test_real_matcher_needs_rxnorm_dir():
    from streaming.pipeline import build_components

    with pytest.raises(ValueError):
        build_components("real-matcher")
