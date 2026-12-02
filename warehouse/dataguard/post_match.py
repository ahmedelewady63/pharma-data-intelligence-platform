"""Post-match checks: how much of the data the matcher could not match.

Definitions come from contracts/contracts.yaml: in match_drug a NULL RXCUI means Unknown, and
in dim_drug the Unknown row has rxnorm_key = -1. Thresholds are not set here; the numbers go
into quality metrics so drift between quarters is visible. Agree the definitions with M2 and
M6 so dbt tests do not repeat these checks.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from dataguard.profiling import is_missing


def match_rate(rows: Sequence[dict[str, Any]], rxcui_field: str = "RXCUI") -> dict[str, Any]:
    """Share of match_drug rows that got an RXCUI."""
    total = len(rows)
    matched = sum(1 for row in rows if not is_missing(row.get(rxcui_field)))
    return {
        "rows": total,
        "matched": matched,
        "unmatched": total - matched,
        "match_rate": round(matched / total, 4) if total else None,
    }


def unknown_rate(
    rows: Sequence[dict[str, Any]], key_field: str = "rxnorm_key", unknown_key: int = -1
) -> dict[str, Any]:
    """Share of dim_drug rows that point to the Unknown RxNorm row (key -1)."""
    total = len(rows)
    unknown = 0
    for row in rows:
        value = row.get(key_field)
        try:
            if value is not None and int(value) == unknown_key:
                unknown += 1
        except (TypeError, ValueError):
            continue
    return {
        "rows": total,
        "unknown": unknown,
        "unknown_rate": round(unknown / total, 4) if total else None,
    }
