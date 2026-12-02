"""PROVISIONAL reconstruction of common.interfaces - see common/__init__.py.

Contract surface required by matching/engine.py and its tests:
- MatchStatus: enum with MATCHED, NEEDS_REVIEW, UNMATCHED, CONFLICT
- Evidence: rule (str), detail (str), score (float | None)
- MatchResult: original_record_id, original_drug_name, matched_drug_id,
  match_status, confidence_score, matching_evidence, reference_source
- record_id(record): stable id for a source record; M2's tests expect
  record_id({"primaryid": "100", ...}) == "100"
"""
from __future__ import annotations

import enum
import hashlib
import json
from dataclasses import dataclass, field
from typing import Any, Optional


class MatchStatus(enum.Enum):
    MATCHED = "MATCHED"
    NEEDS_REVIEW = "NEEDS_REVIEW"
    UNMATCHED = "UNMATCHED"
    CONFLICT = "CONFLICT"


@dataclass(frozen=True)
class Evidence:
    rule: str
    detail: str = ""
    score: Optional[float] = None


@dataclass(frozen=True)
class MatchResult:
    original_record_id: str
    original_drug_name: Optional[str]
    matched_drug_id: Optional[str]
    match_status: MatchStatus
    confidence_score: float
    matching_evidence: tuple = field(default_factory=tuple)
    reference_source: Optional[str] = None


def record_id(record: dict[str, Any]) -> str:
    """Stable id for a source record.

    Uses the FAERS primaryid when present; otherwise a deterministic hash of
    the record contents so batch reruns keep the same ids.
    """
    for key in ("primaryid", "record_id", "id"):
        value = record.get(key)
        if value is not None:
            return str(value)
    payload = json.dumps(record, sort_keys=True, default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
