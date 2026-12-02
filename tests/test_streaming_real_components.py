"""Pipeline with BOTH real components (member 2 matcher + member 3 guard).

Skipped unless `matching/` and `dataguard/` are importable (they are other members' packages).
"""

import json
import sqlite3

import pytest

pytest.importorskip("pyspark")
pytest.importorskip("pyarrow")
pytest.importorskip("rapidfuzz")
pytest.importorskip("matching.engine")
pytest.importorskip("dataguard.engine")

import pyarrow as pa  # noqa: E402
import pyarrow.parquet as pq  # noqa: E402

from streaming.pipeline import run  # noqa: E402
from streaming.sample_events import make_event  # noqa: E402


def test_pipeline_with_real_guard_and_real_matcher(tmp_path):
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
    events = [
        make_event("A-1", "A", 1, "Tylenol", prod_ai="Acetaminophen"),  # good
        make_event("B-1", None, 1, "Tylenol"),  # no primaryid -> REJECTED
        make_event("C-1", "C", 1, None),  # null drugname -> ACCEPTED (policy accept)
        make_event("D-1", "D", 1, "Tylenol", prod_ai="Acetaminophen", age=200),  # warning
    ]
    (inp / "e.jsonl").write_text("\n".join(json.dumps(x) for x in events) + "\n")

    sink = run(
        tmp_path / "ck", tmp_path / "o.db", components="real", once=True,
        input_dir=inp, rxnorm_dir=rx,
    )  # fmt: skip
    with sqlite3.connect(sink.path) as con:
        processed = {r[0]: r[1:] for r in con.execute(
            "SELECT event_id, match_status, quality_status FROM processed")}  # fmt: skip
        rejected = [r[0] for r in con.execute("SELECT event_id FROM rejected")]
        review = {r[0]: r[1] for r in con.execute(
            "SELECT event_id, review_reason FROM needs_review")}  # fmt: skip
    assert processed["A-1"] == ("MATCHED", "ACCEPTED")
    assert processed["C-1"][0] == "UNMATCHED"
    assert processed["D-1"][1] == "NEEDS_REVIEW"
    assert rejected == ["B-1"]
    assert "D-1" in review and "guard" in review["D-1"]
    assert "A-1" not in review


def test_real_guard_without_package_gives_clear_error(monkeypatch):
    import importlib

    from streaming import pipeline

    def fail(name):
        raise ImportError(name)

    monkeypatch.setattr(importlib, "import_module", fail)
    with pytest.raises(RuntimeError, match="dataguard"):
        pipeline.load_real_guard()
