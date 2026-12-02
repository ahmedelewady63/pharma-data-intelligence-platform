import json

import pytest

pytest.importorskip("pyspark")

from streaming.pipeline import run  # noqa: E402
from streaming.sample_events import make_event, write_mixed_events  # noqa: E402


def _rows(sink, table):
    import sqlite3

    with sqlite3.connect(sink.path) as con:
        con.row_factory = sqlite3.Row
        return [dict(r) for r in con.execute(f"SELECT * FROM {table}")]


def test_file_stream_end_to_end_and_restart_is_idempotent(tmp_path):
    input_dir = tmp_path / "in"
    write_mixed_events(input_dir)
    checkpoint = tmp_path / "ckpt"
    db = tmp_path / "out" / "streaming.db"

    sink = run(checkpoint, db, once=True, input_dir=input_dir)
    assert sink.count("processed") == 2
    assert sink.count("rejected") == 5
    assert sink.count("needs_review") == 0
    assert sink.count("metrics") >= 1
    # the malformed line is kept as text, not lost
    raws = [r["raw_record"] for r in _rows(sink, "rejected")]
    assert any("not json" in r or "{" in r for r in raws)
    assert all(r for r in raws)

    # same checkpoint: nothing new, no duplicate rows
    sink = run(checkpoint, db, once=True, input_dir=input_dir)
    assert sink.count("processed") == 2
    assert sink.count("rejected") == 5


def test_replay_after_checkpoint_loss_is_idempotent_and_counted(tmp_path):
    input_dir = tmp_path / "in"
    write_mixed_events(input_dir)
    db = tmp_path / "out" / "streaming.db"
    run(tmp_path / "ckpt1", db, once=True, input_dir=input_dir)
    # new checkpoint = Spark forgets everything and replays the whole input
    sink = run(tmp_path / "ckpt2", db, once=True, input_dir=input_dir)
    assert sink.count("processed") == 2
    assert sink.count("rejected") == 5
    last = max(
        _rows(sink, "metrics"), key=lambda r: r["batch_id"] if r["already_seen_rows"] else -1
    )
    assert last["already_seen_rows"] == 7
    assert all(r["duration_ms"] is not None for r in _rows(sink, "metrics"))


def test_crash_then_restart_loses_nothing(tmp_path):
    input_dir = tmp_path / "in"
    write_mixed_events(input_dir)
    checkpoint = tmp_path / "ckpt"
    db = tmp_path / "out" / "streaming.db"

    def crash_wrapper(handle):
        def inner(df, batch_id):
            handle(df, batch_id)
            raise RuntimeError("simulated crash after writing, before the checkpoint commit")

        return inner

    with pytest.raises(Exception):  # noqa: B017  (Spark wraps the error)
        run(checkpoint, db, once=True, input_dir=input_dir, wrapper=crash_wrapper)

    sink = run(checkpoint, db, once=True, input_dir=input_dir)  # restart, same checkpoint
    assert sink.count("processed") == 2
    assert sink.count("rejected") == 5


def test_json_valid_file_line_roundtrip(tmp_path):
    # a hand-written event file with one corrupt line -> the corrupt text is stored
    d = tmp_path / "in"
    d.mkdir()
    (d / "a.jsonl").write_text(json.dumps(make_event("1-1", "1", 1, "ASPIRIN")) + "\n{broken\n")
    sink = run(tmp_path / "c", tmp_path / "o.db", once=True, input_dir=d)
    assert sink.count("processed") == 1
    assert [r["raw_record"] for r in _rows(sink, "rejected")] == ["{broken"]
