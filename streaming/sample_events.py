"""Test/demo events for the streaming job (clearly synthetic; not the team's data/sample).

python -m streaming.sample_events /tmp/pharma-demo-input
"""

from __future__ import annotations

import json
import sys
from pathlib import Path


def make_event(event_id, primaryid, drug_seq, drugname, **overrides):
    event = {
        "event_id": event_id,
        "schema_version": "1.0",
        "source": "SYNTHETIC",
        "primaryid": primaryid,
        "caseid": None,
        "caseversion": 1,
        "drug_seq": drug_seq,
        "role_cod": "PS",
        "drugname": drugname,
        "prod_ai": None,
        "route": "ORAL",
        "dose_form": None,
        "dose_amt": None,
        "dose_unit": None,
        "dose_freq": None,
        "nda_num": None,
        "reactions": [],
        "outcomes": [],
        "age": None,
        "age_cod": None,
        "sex": None,
        "occp_cod": None,
        "reporter_country": "US",
        "occr_country": "US",
        "event_dt": None,
        "fda_dt": "2025-02-01",
        "produced_at": "2026-11-28T12:00:00Z",
    }
    event.update(overrides)
    return event


def mixed_event_lines() -> list[str]:
    """8 lines: 2 good, 4 bad (empty/null drugname, null primaryid, null drug_seq),
    1 duplicate event_id, 1 malformed JSON line."""
    good = make_event("TEST-1-1", "TEST-1", 1, "ACETAMINOPHEN", reactions=["NAUSEA"])
    return [
        json.dumps(good),
        json.dumps(make_event("TEST-2-1", "TEST-2", 1, "AMOXICILLIN", reactions=["RASH"])),
        json.dumps(make_event("BAD-3-1", "BAD-3", 1, "")),
        json.dumps(make_event("BAD-4-1", "BAD-4", 1, None)),
        json.dumps(make_event("BAD-5-1", None, 1, "IBUPROFEN")),
        json.dumps(make_event("BAD-6-1", "BAD-6", None, "ASPIRIN")),
        json.dumps(good),
        "{this is not valid json",
    ]


def write_mixed_events(directory) -> Path:
    path = Path(directory) / "events_mixed.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(mixed_event_lines()) + "\n", encoding="utf-8")
    return path


if __name__ == "__main__":
    print(write_mixed_events(sys.argv[1] if len(sys.argv) > 1 else "demo_input"))
