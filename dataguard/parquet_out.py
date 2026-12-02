"""Parquet outputs under DATA_DIR/processed/dataguard/ (PDF handoff H6, owner M3 only).

One file per run and source in a folder per table:

    <processed>/dataguard/<table>/<run_id>__<source>.parquet

Files are never appended to or overwritten by another run, so the folder is the history.
Needs `pyarrow` (requirements/dataguard.txt). The path comes from common.settings (DATA_DIR).
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from common.interfaces import QualityStatus
from common.settings import layer_dir
from dataguard.engine import TableReport
from dataguard.observations import OBSERVATION_COLUMNS

TABLES = (
    "rejected_records",
    "needs_review_records",
    "incident_log",
    "quality_metrics",
    "quality_summary",
    "profiling_reports",
    "quality_observations",
)


def default_out_dir() -> Path:
    return layer_dir("processed") / "dataguard"


def _pa() -> Any:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as error:  # pragma: no cover - depends on the environment
        raise RuntimeError(
            "pyarrow is not installed. Run: pip install -r requirements/dataguard.txt"
        ) from error
    return pa, pq


def _schemas() -> dict[str, Any]:
    pa, _ = _pa()
    s, i, f, ls = pa.string(), pa.int64(), pa.float64(), pa.list_(pa.string())
    record = [
        ("run_id", s),
        ("source", s),
        ("timestamp", s),
        ("row_index", i),
        ("record_id", s),
        ("status", s),
        ("quality_score", f),
        ("rule_ids", ls),
        ("reasons", ls),
        ("original_record", s),
    ]
    return {
        "rejected_records": pa.schema(record),
        "needs_review_records": pa.schema(record),
        "incident_log": pa.schema(
            [
                ("run_id", s),
                ("source", s),
                ("timestamp", s),
                ("row_index", i),
                ("record_id", s),
                ("rule_id", s),
                ("field", s),
                ("severity", s),
                ("message", s),
            ]
        ),
        "quality_metrics": pa.schema(
            [
                ("run_id", s),
                ("source", s),
                ("rule_id", s),
                ("rule_type", s),
                ("severity", s),
                ("dimension", s),
                ("checked", i),
                ("failed", i),
                ("not_applicable", i),
                ("pass_rate", f),
            ]
        ),
        "quality_summary": pa.schema(
            [
                ("run_id", s),
                ("source", s),
                ("timestamp", s),
                ("rows", i),
                ("accepted", i),
                ("needs_review", i),
                ("rejected", i),
                ("table_score", f),
                ("skipped_rules", ls),
                ("skipped_reasons", s),
            ]
        ),
        "profiling_reports": pa.schema(
            [
                ("run_id", s),
                ("source", s),
                ("column_name", s),
                ("row_count", i),
                ("missing", i),
                ("missing_pct", f),
                ("distinct_values", i),
                ("min_value", s),
                ("max_value", s),
                ("top_values", s),
            ]
        ),
        "quality_observations": pa.schema(
            [
                ("run_id", s),
                ("source", s),
                ("metric", s),
                ("numerator", i),
                ("denominator", i),
                ("value", f),
                ("note", s),
            ]
        ),
    }


def _safe(text: str) -> str:
    return re.sub(r"[^A-Za-z0-9_.-]+", "_", text) or "x"


def write_table(
    table: str, rows: Sequence[Mapping[str, Any]], out_dir: str | Path, run_id: str, source: str
) -> Path:
    """Write one Parquet file for this run and source. Refuses to overwrite an existing one."""
    if table not in TABLES:
        raise ValueError(f"unknown table {table!r}")
    pa, pq = _pa()
    schema = _schemas()[table]
    folder = Path(out_dir) / table
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{_safe(run_id)}__{_safe(source)}.parquet"
    if path.exists():
        raise FileExistsError(f"{path} already exists; use a new run id")
    columns = {name: [row.get(name) for row in rows] for name in schema.names}
    pq.write_table(pa.Table.from_pydict(columns, schema=schema), path)
    return path


def build_tables(
    report: TableReport, records: Sequence[Mapping[str, Any]], stamp: str
) -> dict[str, list[dict[str, Any]]]:
    if len(records) != len(report.results):
        raise ValueError("records and report.results must be the same length")
    out: dict[str, list[dict[str, Any]]] = {
        "rejected_records": [],
        "needs_review_records": [],
        "incident_log": [],
        "quality_metrics": [],
        "quality_summary": [],
    }
    for index, (record, result) in enumerate(zip(records, report.results, strict=False)):
        if result.status is QualityStatus.ACCEPTED:
            continue
        row = {
            "run_id": report.run_id,
            "source": report.source,
            "timestamp": stamp,
            "row_index": index,
            "record_id": result.record_id,
            "status": result.status.value,
            "quality_score": result.quality_score,
            "rule_ids": [i.rule_id for i in result.issues],
            "reasons": [i.message for i in result.issues],
            "original_record": json.dumps(dict(record), ensure_ascii=False, default=str),
        }
        target = (
            "rejected_records"
            if result.status is QualityStatus.REJECTED
            else "needs_review_records"
        )
        out[target].append(row)
        for issue in result.issues:
            out["incident_log"].append(
                {
                    "run_id": report.run_id,
                    "source": report.source,
                    "timestamp": stamp,
                    "row_index": index,
                    "record_id": result.record_id,
                    "rule_id": issue.rule_id,
                    "field": issue.field,
                    "severity": issue.severity,
                    "message": issue.message,
                }
            )
    for rule_id, item in report.rule_stats.items():
        out["quality_metrics"].append(
            {
                "run_id": report.run_id,
                "source": report.source,
                "rule_id": rule_id,
                "rule_type": item.rule.type,
                "severity": item.rule.severity,
                "dimension": item.rule.dimension,
                "checked": item.checked,
                "failed": item.failed,
                "not_applicable": item.not_applicable,
                "pass_rate": item.pass_rate,
            }
        )
    counts = report.status_counts
    out["quality_summary"].append(
        {
            "run_id": report.run_id,
            "source": report.source,
            "timestamp": stamp,
            "rows": len(records),
            "accepted": counts["ACCEPTED"],
            "needs_review": counts["NEEDS_REVIEW"],
            "rejected": counts["REJECTED"],
            "table_score": report.score,
            "skipped_rules": report.skipped_rules,
            "skipped_reasons": json.dumps(report.skipped_reasons, ensure_ascii=False),
        }
    )
    return out


def write_parquet_outputs(
    report: TableReport,
    records: Sequence[Mapping[str, Any]],
    out_dir: str | Path | None = None,
    now: datetime | None = None,
) -> dict[str, Path]:
    """Write rejected, needs-review, incident, metrics and summary tables for one run."""
    stamp = (now or datetime.now(timezone.utc)).isoformat(timespec="seconds")
    folder = Path(out_dir) if out_dir is not None else default_out_dir()
    tables = build_tables(report, records, stamp)
    return {
        name: write_table(name, rows, folder, report.run_id, report.source)
        for name, rows in tables.items()
    }


def write_observations(
    rows: Sequence[Mapping[str, Any]], out_dir: str | Path | None, run_id: str, source: str
) -> Path:
    full = [dict(r, run_id=run_id, source=source) for r in rows]
    for r in full:
        missing = set(OBSERVATION_COLUMNS) - set(r)
        if missing:
            raise ValueError(f"observation row lacks {sorted(missing)}")
    folder = Path(out_dir) if out_dir is not None else default_out_dir()
    return write_table("quality_observations", full, folder, run_id, source)
