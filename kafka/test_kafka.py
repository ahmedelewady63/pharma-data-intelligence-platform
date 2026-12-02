"""Offline checks for the event contract, staging mapper, and DLQ routing."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

from kafka.events import iter_staging_events, load_validator, read_jsonl, validation_error
from kafka.producer import publish_record

ROOT = Path(__file__).resolve().parents[1]


class FakePublisher:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str, bytes]] = []

    def publish(self, topic: str, key: str, value: bytes) -> None:
        self.messages.append((topic, key, value))


def test_sample_events_match_contract() -> None:
    validator = load_validator()
    rows = list(read_jsonl(ROOT / "data" / "sample" / "events.jsonl"))
    assert len(rows) >= 2
    for _, event, parse_error in rows:
        assert parse_error is None
        assert validation_error(event, validator) is None


def test_invalid_record_only_goes_to_dlq() -> None:
    publisher = FakePublisher()
    sent = publish_record(
        {"primaryid": "bad"},
        publisher=publisher,
        validator=load_validator(),
        events_topic="events",
        dlq_topic="events.dlq",
        source_name="unit-test",
        source_line=8,
    )
    assert sent is False
    assert len(publisher.messages) == 1
    topic, _, value = publisher.messages[0]
    assert topic == "events.dlq"
    assert json.loads(value)["source_line"] == 8


def test_valid_record_goes_to_main_topic() -> None:
    _, event, _ = next(read_jsonl(ROOT / "data" / "sample" / "events.jsonl"))
    publisher = FakePublisher()
    assert publish_record(
        event,
        publisher=publisher,
        validator=load_validator(),
        events_topic="events",
        dlq_topic="events.dlq",
        source_name="unit-test",
    ) is True
    assert publisher.messages[0][0] == "events"
    assert json.loads(publisher.messages[0][2]) == event


def test_staging_mapper_yields_one_event_per_drug(tmp_path: Path) -> None:
    con = duckdb.connect()
    try:
        con.execute(
            "CREATE TABLE demo(primaryid VARCHAR, caseid VARCHAR, caseversion INTEGER, "
            "age DOUBLE, age_cod VARCHAR, sex VARCHAR, occp_cod VARCHAR, "
            "reporter_country VARCHAR, occr_country VARCHAR, event_dt DATE, fda_dt DATE)"
        )
        con.execute(
            "INSERT INTO demo VALUES "
            "('P1\n','C1',1,44,'YR','F',NULL,'US','US',DATE '2025-01-01',DATE '2025-02-01')"
        )
        con.execute(
            "CREATE TABLE drug(primaryid VARCHAR, drug_seq INTEGER, role_cod VARCHAR, "
            "drugname VARCHAR, prod_ai VARCHAR, route VARCHAR, dose_form VARCHAR, "
            "dose_amt DOUBLE, dose_unit VARCHAR, dose_freq VARCHAR, nda_num VARCHAR)"
        )
        con.execute(
            "INSERT INTO drug VALUES "
            "('P1\n',1,'PS','DRUG A','ING A','ORAL','TAB',10,'MG','QD',NULL), "
            "('P1\n',2,'C','DRUG B','ING B','ORAL','CAP',20,'MG','BID',NULL)"
        )
        con.execute("CREATE TABLE reac(primaryid VARCHAR, pt VARCHAR)")
        con.execute("INSERT INTO reac VALUES ('P1\n','HEADACHE'),('P1\n','NAUSEA')")
        con.execute("CREATE TABLE outc(primaryid VARCHAR, outc_cod VARCHAR)")
        con.execute("INSERT INTO outc VALUES ('P1\n','OT')")
        for name in ("demo", "drug", "reac", "outc"):
            target = (tmp_path / f"stg_faers_{name}.parquet").as_posix()
            con.execute(f"COPY {name} TO '{target}' (FORMAT PARQUET)")
    finally:
        con.close()

    events = list(iter_staging_events(tmp_path))
    assert len(events) == 2
    assert events[0]["event_id"] == "P1-1"
    assert events[1]["event_id"] == "P1-2"
    assert events[0]["primaryid"] == "P1"
    assert events[0]["reactions"] == ["HEADACHE", "NAUSEA"]
    assert events[0]["outcomes"] == ["OT"]
    validator = load_validator()
    assert all(validation_error(event, validator) is None for event in events)
    assert len(list(iter_staging_events(tmp_path, limit=1))) == 1
