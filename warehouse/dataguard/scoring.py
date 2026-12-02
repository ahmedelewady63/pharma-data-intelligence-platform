"""Status decision and Data Quality Score.

These numbers are the STARTING PROPOSAL from the project PDF (decision D5). They are not
final: the project owner approves them in an ADR, and they are tuned on real data.
Every constant is here so changing a number never touches the rule engine.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from common.interfaces import Issue, QualityStatus

ERROR_PENALTY = 25.0
WARNING_PENALTY = 5.0
# Batch score weights by quality dimension (sum = 100).
DIMENSION_WEIGHTS = {
    "completeness": 30.0,
    "validity": 30.0,
    "uniqueness": 20.0,
    "consistency": 20.0,
}


def decide_status(issues: Iterable[Issue]) -> QualityStatus:
    """Any error -> REJECTED. Only warnings -> NEEDS_REVIEW. No issues -> ACCEPTED."""
    severities = {issue.severity for issue in issues}
    if "error" in severities:
        return QualityStatus.REJECTED
    if "warning" in severities:
        return QualityStatus.NEEDS_REVIEW
    return QualityStatus.ACCEPTED


def record_score(issues: Iterable[Issue]) -> float:
    """100 minus the penalties of all issues, never below 0."""
    penalty = 0.0
    for issue in issues:
        penalty += ERROR_PENALTY if issue.severity == "error" else WARNING_PENALTY
    return max(0.0, 100.0 - penalty)


def table_score(dimension_stats: Mapping[str, tuple[int, int]]) -> float | None:
    """Weighted pass rate over the dimensions that have checks.

    dimension_stats maps a dimension to (checked, failed). A dimension with no checks is left
    out and the remaining weights are rescaled. Returns None when nothing was checked.
    """
    total_weight = 0.0
    total = 0.0
    for dimension, weight in DIMENSION_WEIGHTS.items():
        checked, failed = dimension_stats.get(dimension, (0, 0))
        if checked <= 0:
            continue
        total_weight += weight
        total += weight * (checked - failed) / checked
    if total_weight == 0:
        return None
    return round(100.0 * total / total_weight, 2)
