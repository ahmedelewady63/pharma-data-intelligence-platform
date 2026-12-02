import os

import pytest

from streaming.sinks import COLUMNS, make_sink

PG = os.environ.get("PG_TEST_URL")


def _row(i, name="A"):
    return {
        "event_id": f"e{i}",
        "original_drug_name": name,
        "match_status": "UNMATCHED",
        "matched_drug_id": None,
        "confidence_score": 0.0,
        "matching_evidence": "[]",
        "quality_status": "ACCEPTED",
        "processed_at": "t",
        "batch_id": 0,
    }


def _check(sink):
    sink.write("processed", [_row(1), _row(2)])
    sink.write("processed", [_row(1, "CHANGED"), _row(3)])  # replay + new
    assert sink.count("processed") == 3
    assert sink.known_ids(["e1", "e9"]) == {"e1"}
    sink.write("processed", [])  # empty write is a no-op


def test_sqlite_upsert(tmp_path):
    _check(make_sink(tmp_path / "x.db"))


def test_sqlite_url_form(tmp_path):
    _check(make_sink(f"sqlite:///{tmp_path}/y.db"))


def test_every_table_has_event_or_batch_key():
    assert {t: c[0][0] for t, c in COLUMNS.items()} == {
        "processed": "event_id",
        "rejected": "event_id",
        "needs_review": "event_id",
        "metrics": "batch_id",
    }


@pytest.mark.skipif(not PG, reason="set PG_TEST_URL to test PostgreSQL")
def test_postgres_upsert():
    import psycopg

    def drop_tables():
        with psycopg.connect(PG) as con:
            for t in COLUMNS:
                con.execute(f"DROP TABLE IF EXISTS {t}")

    drop_tables()
    try:
        _check(make_sink(PG))
    finally:
        drop_tables()  # leave the database clean for the real pipeline
