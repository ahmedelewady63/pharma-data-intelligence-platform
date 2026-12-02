import json

import pytest

pytest.importorskip("pyspark")

from streaming.dlq import build_envelope  # noqa: E402
from streaming.pipeline import parse_kafka_frame  # noqa: E402
from streaming.schema import CORRUPT_COLUMN, EVENT_SCHEMA  # noqa: E402


def test_schema_still_27_fields():
    assert len(EVENT_SCHEMA.fields) == 27


def test_parse_kafka_frame_good_bad_and_extra_fields():
    good = json.dumps({"event_id": "1-1", "drugname": "X", "unknown": 5}).encode()
    out = parse_kafka_frame([{"value": good}, {"value": b"{oops"}, {"value": b"[1,2]"}])
    assert out[0]["event_id"] == "1-1" and "unknown" not in out[0]
    assert out[1][CORRUPT_COLUMN] == "{oops" and out[1]["event_id"] is None
    assert out[2][CORRUPT_COLUMN] == "[1,2]"


def test_dlq_envelope_has_producer_fields():
    row = {"event_id": "e", "issues": "[]", "raw_record": '{"a": 1}', "processed_at": "t"}
    env = build_envelope(row, "topic")
    assert set(env) == {
        "source_topic",
        "source_name",
        "source_line",
        "error",
        "error_stage",
        "reason",
        "failed_at",
        "original_record",
    }
    assert env["original_record"] == {"a": 1}
    assert env["error_stage"] == "dataguard"
    issues = '[{"rule_id": "required_field", "message": "drugname is required"}]'
    assert build_envelope({**row, "issues": issues}, "t")["reason"] == "drugname is required"
    assert build_envelope({**row, "raw_record": "{bad"}, "t")["original_record"] == "{bad"
