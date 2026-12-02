"""Write DataGuard outputs: rejected records, incident log and quality metrics.

No record is deleted. Every non-accepted record is written with its original content, the
rule ids that failed, the reasons and a timestamp. Files are appended to, so many runs build
a history (this is what lets us see drift between quarters). Formats are JSON Lines and CSV
because they need nothing beyond Python. Parquet (the PDF's handoff format) needs pyarrow,
which is not in requirements-dev yet.
"""

from __future__ import annotations

import csv
import json
from collections.abc import Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from common.interfaces import QualityStatus
from dataguard.engine import TableReport

METRIC_COLUMNS = (
    "run_id",
    "source",
    "rule_id",
    "rule_type",
    "severity",
    "dimension",
    "checked",
    "failed",
    "not_applicable",
    "pass_rate",
)
FILES = {
    "rejected": "rejected_records.jsonl",
    "needs_review": "needs_review_records.jsonl",
    "incidents": "incident_log.jsonl",
    "summary": "quality_summary.jsonl",
    "metrics": "quality_metrics.csv",
}


def _append_json(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("a", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, default=str) + "\n")


def write_outputs(
    report: TableReport,
    records: Sequence[dict[str, Any]],
    out_dir: str | Path,
    now: datetime | None = None,
) -> dict[str, Path]:
    """Append this run's results to out_dir and return the file paths."""
    if len(records) != len(report.results):
        raise ValueError("records and report.results must be the same length")
    folder = Path(out_dir)
    folder.mkdir(parents=True, exist_ok=True)
    stamp = (now or datetime.now(timezone.utc)).isoformat(timespec="seconds")
    paths = {name: folder / filename for name, filename in FILES.items()}

    rejected: list[dict[str, Any]] = []
    review: list[dict[str, Any]] = []
    incidents: list[dict[str, Any]] = []
    for index, (record, result) in enumerate(zip(records, report.results, strict=False)):
        if result.status is QualityStatus.ACCEPTED:
            continue
        row = {
            "timestamp": stamp,
            "run_id": report.run_id,
            "source": report.source,
            "row_index": index,
            "record_id": result.record_id,
            "status": result.status.value,
            "quality_score": result.quality_score,
            "rule_ids": [issue.rule_id for issue in result.issues],
            "reasons": [issue.message for issue in result.issues],
            "original_record": record,
        }
        (rejected if result.status is QualityStatus.REJECTED else review).append(row)
        for issue in result.issues:
            incidents.append(
                {
                    "timestamp": stamp,
                    "run_id": report.run_id,
                    "source": report.source,
                    "row_index": index,
                    "record_id": result.record_id,
                    "rule_id": issue.rule_id,
                    "field": issue.field,
                    "severity": issue.severity,
                    "message": issue.message,
                }
            )
    _append_json(paths["rejected"], rejected)
    _append_json(paths["needs_review"], review)
    _append_json(paths["incidents"], incidents)

    counts = report.status_counts
    _append_json(
        paths["summary"],
        [
            {
                "timestamp": stamp,
                "run_id": report.run_id,
                "source": report.source,
                "rows": len(records),
                "accepted": counts["ACCEPTED"],
                "needs_review": counts["NEEDS_REVIEW"],
                "rejected": counts["REJECTED"],
                "table_score": report.score,
                "skipped_rules": report.skipped_rules,
            }
        ],
    )

    is_new = not paths["metrics"].exists()
    with paths["metrics"].open("a", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        if is_new:
            writer.writerow(METRIC_COLUMNS)
        for rule_id, item in report.rule_stats.items():
            rule = item.rule
            writer.writerow(
                [
                    report.run_id,
                    report.source,
                    rule_id,
                    rule.type,
                    rule.severity,
                    rule.dimension,
                    item.checked,
                    item.failed,
                    item.not_applicable,
                    "" if item.pass_rate is None else item.pass_rate,
                ]
            )
    return paths
