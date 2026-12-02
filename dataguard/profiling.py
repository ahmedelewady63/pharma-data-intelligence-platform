"""Starter data profiler for DataGuard.

Works on the neutral batch format used across the project: a list of plain dicts.
Reports row count, missing values per column, duplicate rows, distinct counts and the most
common values. Standard library only.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Sequence
from typing import Any


def is_missing(value: Any) -> bool:
    """None or an empty/blank string counts as missing."""
    if value is None:
        return True
    return isinstance(value, str) and value.strip() == ""


def typed_key(value: Any) -> tuple[str, str]:
    """Return a hashable key that keeps the type, so None != "None" and 1 != "1".

    Dicts and lists are compared by their JSON form with sorted keys, so the order of
    dict keys does not matter. Values JSON cannot encode fall back to repr().
    """
    kind = type(value).__name__
    if isinstance(value, (dict, list, tuple)):
        return kind, json.dumps(value, sort_keys=True, default=repr)
    return kind, repr(value)


def profile_records(
    records: Sequence[dict[str, Any]],
    key_columns: Sequence[str] | None = None,
) -> dict[str, Any]:
    """Profile a batch of records.

    key_columns: columns that identify a record (for example ["primaryid", "drug_seq"]).
    If omitted, a duplicate means every column is identical. Raises ValueError if a key
    column is empty, repeated, or does not appear in any record.
    """
    row_count = len(records)

    columns: list[str] = []
    for record in records:
        for name in record:
            if name not in columns:
                columns.append(name)

    if key_columns is not None:
        key_names = list(key_columns)
        if not key_names:
            raise ValueError("key_columns must not be empty")
        if len(set(key_names)) != len(key_names):
            raise ValueError("key_columns contains a repeated column")
        unknown = [name for name in key_names if name not in columns]
        if unknown:
            raise ValueError(f"key column(s) not found in the data: {unknown}")
    else:
        key_names = columns

    missing: dict[str, dict[str, Any]] = {}
    for name in columns:
        count = sum(1 for r in records if is_missing(r.get(name)))
        missing[name] = {
            "missing_count": count,
            "missing_pct": round(100.0 * count / row_count, 2) if row_count else 0.0,
        }

    seen: set[tuple[tuple[str, str], ...]] = set()
    duplicate_rows = 0
    for record in records:
        key = tuple(typed_key(record.get(name)) for name in key_names)
        if key in seen:
            duplicate_rows += 1
        else:
            seen.add(key)

    return {
        "row_count": row_count,
        "column_count": len(columns),
        "columns": missing,
        "duplicate_key": key_names,
        "duplicate_rows": duplicate_rows,
    }


def profile_detailed(
    records: Sequence[dict[str, Any]],
    key_columns: Sequence[str] | None = None,
    top_n: int = 5,
) -> dict[str, Any]:
    """profile_records plus distinct count and most common values for each column.

    The most common values answer questions like "which values does
    classification_for_rate_setting really have?" before a rule is written.
    """
    report = profile_records(records, key_columns)
    for name, stats in report["columns"].items():
        counts: Counter[tuple[str, str]] = Counter()
        shown: dict[tuple[str, str], Any] = {}
        for record in records:
            value = record.get(name)
            if is_missing(value):
                continue
            key = typed_key(value)
            counts[key] += 1
            shown.setdefault(key, value)
        ranked = sorted(counts.items(), key=lambda item: (-item[1], str(shown[item[0]])))
        stats["distinct_count"] = len(counts)
        stats["top_values"] = [{"value": shown[key], "count": n} for key, n in ranked[:top_n]]
    return report
