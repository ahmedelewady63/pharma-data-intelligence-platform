"""Build a small SQLite file with M5's four tables (same columns and kinds as M5's sinks.py).

Used to test extract_m5.py and the dbt m5 models without a SQL Server. The event ids match
primaryid-drug_seq of the committed sample pack (1001-1, 1001-2, ...), plus the odd cases M5
can produce: a raw-<hash> id, a CONFLICT row, a rejected row, a duplicate-batch metrics row.
"""
from __future__ import annotations

import json
import sqlite3
import sys
from pathlib import Path

DDL = {
    "processed": "event_id TEXT PRIMARY KEY, original_drug_name TEXT, match_status TEXT, matched_drug_id TEXT, confidence_score REAL, matching_evidence TEXT, quality_status TEXT, processed_at TEXT, batch_id INTEGER",
    "rejected": "event_id TEXT PRIMARY KEY, drugname TEXT, quality_status TEXT, issues TEXT, raw_record TEXT, processed_at TEXT, batch_id INTEGER",
    "needs_review": "event_id TEXT PRIMARY KEY, original_drug_name TEXT, review_reason TEXT, match_status TEXT, quality_status TEXT, processed_at TEXT, batch_id INTEGER",
    "metrics": "batch_id INTEGER PRIMARY KEY, input_rows INTEGER, duplicate_rows INTEGER, already_seen_rows INTEGER, processed_rows INTEGER, rejected_rows INTEGER, needs_review_rows INTEGER, duration_ms INTEGER, processed_at TEXT",
}


def build(path: Path) -> None:
    if path.exists():
        path.unlink()
    con = sqlite3.connect(path)
    for t, cols in DDL.items():
        con.execute(f"CREATE TABLE {t} ({cols})")
    t0, t1 = "2026-11-29T14:00:00.123456+00:00", "2026-11-29T14:00:05.654321+00:00"
    ev = lambda rule, detail, score: json.dumps([{"rule": rule, "detail": detail, "score": score}])  # noqa: E731
    con.executemany("INSERT INTO processed VALUES (?,?,?,?,?,?,?,?,?)", [
        ("1001-1", "TYLENOL", "MATCHED", "161", 0.95, ev("exact", "brand", 0.95), "ACCEPTED", t0, 0),
        ("1001-2", "IBUPROFEN", "MATCHED", "5640", 0.99, ev("exact", "ingredient", 0.99), "ACCEPTED", t0, 0),
        ("1002-1", "ADVIL", "NEEDS_REVIEW", "5640", 0.81, ev("fuzzy", "advil~ibuprofen", 0.81), "ACCEPTED", t0, 0),
        ("1003-1", "ACETAMINOPHEN", "CONFLICT", None, 0.98, ev("conflict", "many SCD", 0.98), "ACCEPTED", t1, 1),
        ("1003-2", "UNKNOWNDRUGX", "UNMATCHED", None, 0.0, "[]", "NEEDS_REVIEW", t1, 1),
        ("raw-0123456789abcdef", None, "UNMATCHED", None, 0.0, "[]", "ACCEPTED", t1, 1),
        ("9999999-1", "NOSUCHEVENT", "MATCHED", "161", 0.9, ev("exact", "x", 0.9), "ACCEPTED", t1, 1),
    ])
    con.executemany("INSERT INTO rejected VALUES (?,?,?,?,?,?,?)", [
        ("1004-1", "", "REJECTED", json.dumps([{"rule_id": "faers.primaryid.not_null", "field": "primaryid", "message": "primaryid is required", "severity": "error"}]),
         json.dumps({"event_id": "1004-1", "drug_seq": 1}), t0, 0),
        ("raw-fedcba9876543210", None, "REJECTED", json.dumps([{"rule_id": "json.parse", "field": None, "message": "malformed JSON", "severity": "error"}]),
         "{not json", t1, 1),
    ])
    con.executemany("INSERT INTO needs_review VALUES (?,?,?,?,?,?,?)", [
        ("1002-1", "ADVIL", "match", "NEEDS_REVIEW", "ACCEPTED", t0, 0),
        ("1003-1", "ACETAMINOPHEN", "match", "CONFLICT", "ACCEPTED", t1, 1),
        ("1003-2", "UNKNOWNDRUGX", "guard", "UNMATCHED", "NEEDS_REVIEW", t1, 1),
    ])
    con.executemany("INSERT INTO metrics VALUES (?,?,?,?,?,?,?,?,?)", [
        (0, 6, 1, 0, 3, 1, 1, 420, t0),
        (1, 6, 0, 1, 4, 1, 2, 380, t1),
    ])
    con.commit()
    con.close()


if __name__ == "__main__":
    out = Path(sys.argv[1] if len(sys.argv) > 1 else "m5_fixture.db")
    build(out)
    print(f"fixture written: {out}")
