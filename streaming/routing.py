"""Routing rules as pure Python functions (no Spark), so they are easy to test.

Rules (project PDF, gate G3):
- guard REJECTED          -> rejected (never matched)
- guard ACCEPTED          -> matcher -> processed
- guard NEEDS_REVIEW      -> matcher -> processed AND needs_review
- match NEEDS_REVIEW/CONFLICT -> also needs_review
- UNMATCHED rows are kept in processed
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass, field
from typing import Any, Sequence

from common.interfaces import DataGuard, DrugMatcher, MatchStatus, QualityStatus

# Value passed to DataGuard.validate(source=...). Events always carry FAERS-shaped fields, so we
# use "faers" for every event: the guard then also checks drug_seq. Provisional: see DECISIONS.
GUARD_SOURCE = "faers"

REVIEW_MATCH_STATUSES = (MatchStatus.NEEDS_REVIEW, MatchStatus.CONFLICT)


@dataclass
class RoutedBatch:
    processed: list[dict[str, Any]] = field(default_factory=list)
    rejected: list[dict[str, Any]] = field(default_factory=list)
    needs_review: list[dict[str, Any]] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)


def dedupe_in_batch(records: Sequence[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    """Keep the first record of each event_id inside one micro-batch. Returns (kept, dropped)."""
    seen: set[str] = set()
    kept: list[dict[str, Any]] = []
    for rec in records:
        key = rec.get("event_id")
        if key:
            if key in seen:
                continue
            seen.add(key)
        kept.append(rec)
    return kept, len(records) - len(kept)


def raw_text(rec: dict[str, Any]) -> str:
    """The original text of a record: the raw line if Spark could not parse it, else its JSON."""
    corrupt = rec.get("_corrupt_record")
    if corrupt:
        return corrupt
    clean = {k: v for k, v in rec.items() if not k.startswith("_")}
    return json.dumps(clean, ensure_ascii=False, default=str)


def stable_key(rec: dict[str, Any]) -> str:
    """Key for a record without event_id: a hash of its text, so a replay gives the same key."""
    return "raw-" + hashlib.sha1(raw_text(rec).encode("utf-8")).hexdigest()[:16]


def route_batch(
    records: Sequence[dict[str, Any]],
    guard: DataGuard,
    matcher: DrugMatcher,
    batch_id: int,
    processed_at: str,
) -> RoutedBatch:
    out = RoutedBatch()
    unique, duplicates = dedupe_in_batch(records)
    keys = [rec.get("event_id") or stable_key(rec) for rec in unique]

    verdicts = guard.validate_batch(unique, GUARD_SOURCE) if unique else []

    to_match: list[tuple[str, dict[str, Any], Any]] = []
    for key, rec, verdict in zip(keys, unique, verdicts, strict=True):
        if verdict.status is QualityStatus.REJECTED:
            out.rejected.append(
                {
                    "event_id": key,
                    "drugname": rec.get("drugname"),
                    "quality_status": verdict.status.value,
                    "issues": json.dumps([asdict(i) for i in verdict.issues]),
                    "raw_record": raw_text(rec),
                    "processed_at": processed_at,
                    "batch_id": batch_id,
                }
            )
        else:
            to_match.append((key, rec, verdict))

    matches = matcher.match_batch([rec for _, rec, _ in to_match]) if to_match else []
    for (key, _rec, verdict), match in zip(to_match, matches, strict=True):
        out.processed.append(
            {
                "event_id": key,
                "original_drug_name": match.original_drug_name,
                "match_status": match.match_status.value,
                "matched_drug_id": match.matched_drug_id,
                "confidence_score": match.confidence_score,
                "matching_evidence": json.dumps([asdict(e) for e in match.matching_evidence]),
                "quality_status": verdict.status.value,
                "processed_at": processed_at,
                "batch_id": batch_id,
            }
        )
        reasons = []
        if verdict.status is QualityStatus.NEEDS_REVIEW:
            reasons.append("guard")
        if match.match_status in REVIEW_MATCH_STATUSES:
            reasons.append("match")
        if reasons:
            out.needs_review.append(
                {
                    "event_id": key,
                    "original_drug_name": match.original_drug_name,
                    "review_reason": ",".join(reasons),
                    "match_status": match.match_status.value,
                    "quality_status": verdict.status.value,
                    "processed_at": processed_at,
                    "batch_id": batch_id,
                }
            )

    out.metrics = {
        "batch_id": batch_id,
        "input_rows": len(records),
        "duplicate_rows": duplicates,
        "already_seen_rows": 0,
        "processed_rows": len(out.processed),
        "rejected_rows": len(out.rejected),
        "needs_review_rows": len(out.needs_review),
        "duration_ms": 0,
        "processed_at": processed_at,
    }
    return out
