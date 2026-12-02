"""Quality report: one Markdown file built from the DataGuard output tables of the chosen runs.

Reads quality_summary, quality_metrics and quality_observations (Parquet) under the output
folder. Nothing is recomputed: the report only shows what the runs wrote (PDF phase 4,
"M3 quality report").
"""

from __future__ import annotations

from pathlib import Path

from dataguard.duckdb_validate import _duckdb, _lit
from dataguard.parquet_out import _safe, default_out_dir


def _files(folder: Path, table: str, run_ids: list[str] | None) -> list[str]:
    found = sorted((folder / table).glob("*.parquet")) if (folder / table).is_dir() else []
    if run_ids:
        prefixes = tuple(f"{_safe(run_id)}__" for run_id in run_ids)
        found = [p for p in found if p.name.startswith(prefixes)]
    return [str(p) for p in found]


def _cell(value: object) -> str:
    if value is None:
        return ""
    return str(value).replace("|", "/").replace("\n", " ")


def _table(header: list[str], rows: list[tuple]) -> list[str]:
    lines = ["| " + " | ".join(header) + " |", "|" + "|".join(["---"] * len(header)) + "|"]
    for row in rows:
        lines.append("| " + " | ".join(_cell(c) for c in row) + " |")
    return lines


def build_report(
    out_dir: str | Path | None = None, run_ids: list[str] | None = None, top: int = 10
) -> str:
    folder = Path(out_dir) if out_dir is not None else default_out_dir()
    duckdb = _duckdb()
    con = duckdb.connect()
    lines = ["# DataGuard quality report", ""]
    try:
        summary = _files(folder, "quality_summary", run_ids)
        if not summary:
            raise ValueError(f"no quality_summary files found in {folder} (run validate first)")
        files = ", ".join(_lit(p) for p in summary)
        rows = con.execute(
            f"SELECT run_id, source, rows, accepted, needs_review, rejected, table_score, "
            f"skipped_rules FROM read_parquet([{files}]) ORDER BY run_id, source"
        ).fetchall()
        lines += ["## Result per run and source", ""]
        lines += _table(
            [
                "run",
                "source",
                "rows",
                "accepted",
                "needs review",
                "rejected",
                "score",
                "skipped rules",
            ],
            [(*r[:7], ", ".join(r[7] or [])) for r in rows],
        )
        metrics = _files(folder, "quality_metrics", run_ids)
        if metrics:
            files = ", ".join(_lit(p) for p in metrics)
            failing = con.execute(
                f"SELECT run_id, source, rule_id, severity, checked, failed, pass_rate "
                f"FROM read_parquet([{files}]) WHERE failed > 0 ORDER BY failed DESC, rule_id "
                f"LIMIT {int(top)}"
            ).fetchall()
            lines += ["", f"## Rules with the most failures (top {int(top)})", ""]
            lines += (
                _table(
                    ["run", "source", "rule", "severity", "checked", "failed", "pass rate"], failing
                )
                if failing
                else ["No rule failed."]
            )
        obs = _files(folder, "quality_observations", run_ids)
        if obs:
            files = ", ".join(_lit(p) for p in obs)
            rows = con.execute(
                f"SELECT run_id, source, metric, numerator, denominator, value, note "
                f"FROM read_parquet([{files}]) ORDER BY run_id, source, metric"
            ).fetchall()
            lines += ["", "## Observation metrics (post-match and seed checks)", ""]
            lines += _table(
                ["run", "source", "metric", "numerator", "denominator", "value", "note"], rows
            )
        lines += [
            "",
            "## Notes",
            "",
            "- Scores use the proposed formula in docs/decisions/0002 (not approved by the owner).",
            "- Rules listed as skipped did not run (no limit set, or reference data not supplied).",
            "- Rejected and needs-review rows are kept in the Parquet tables with the original record.",  # noqa: E501
        ]
    finally:
        con.close()
    return "\n".join(lines) + "\n"


def write_report(
    out_dir: str | Path | None = None,
    run_ids: list[str] | None = None,
    name: str = "quality_report",
) -> Path:
    folder = Path(out_dir) if out_dir is not None else default_out_dir()
    text = build_report(folder, run_ids)
    target = folder / "reports" / f"{_safe(name)}.md"
    target.parent.mkdir(parents=True, exist_ok=True)
    if target.exists():
        raise FileExistsError(f"{target} already exists; use another --name")
    target.write_text(text, encoding="utf-8")
    return target
