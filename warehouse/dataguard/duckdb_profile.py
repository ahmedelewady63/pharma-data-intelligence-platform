"""Profiling with DuckDB SQL (PDF: "use DuckDB SQL, not heavy profiling tools").

Works on CSV or Parquet files, so it can read data/sample first and the real staging
Parquet later. Every value is read as text (all_varchar) so the profile shows what is in the
file, not what a type guess made of it. Needs the `duckdb` package (requirements/dataguard.txt).

    profile_file("data/sample/nadac.csv", key_columns=["ndc", "effective_date"])
    value_counts("data/sample/nadac.csv", "pharmacy_type_indicator")
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from pathlib import Path
from typing import Any

PROFILE_COLUMNS = (
    "run_id",
    "source",
    "column_name",
    "row_count",
    "missing",
    "missing_pct",
    "distinct_values",
    "min_value",
    "max_value",
    "top_values",
)


def _duckdb() -> Any:
    try:
        import duckdb
    except ImportError as error:  # pragma: no cover - depends on the environment
        raise RuntimeError(
            "duckdb is not installed. Run: pip install -r requirements/dataguard.txt"
        ) from error
    return duckdb


def quote(name: str) -> str:
    """Quote a column name for SQL (column names come from the file, never from SQL text)."""
    return '"' + name.replace('"', '""') + '"'


def _open(path: str | Path) -> tuple[Any, str]:
    duckdb = _duckdb()
    path = Path(path)
    if not path.exists():
        raise FileNotFoundError(f"{path} does not exist")
    con = duckdb.connect(":memory:")
    suffix = path.suffix.lower()
    if suffix == ".parquet":
        relation = con.read_parquet(str(path))
    elif suffix in (".csv", ".txt"):
        relation = con.read_csv(str(path), all_varchar=True, header=True)
    else:
        raise ValueError(f"unsupported file type {suffix!r}; use .csv or .parquet")
    relation.create_view("t")
    return con, "t"


def _missing(column: str) -> str:
    q = quote(column)
    return f"({q} IS NULL OR trim(CAST({q} AS VARCHAR)) = '')"


def profile_file(
    path: str | Path,
    key_columns: Sequence[str] | None = None,
    top_n: int = 5,
) -> dict[str, Any]:
    """Row count, per-column missing %, distinct count, min/max, top values, duplicates."""
    con, view = _open(path)
    try:
        columns = [row[0] for row in con.execute(f"DESCRIBE {view}").fetchall()]
        rows = con.execute(f"SELECT count(*) FROM {view}").fetchone()[0]
        unknown = [k for k in (key_columns or []) if k not in columns]
        if unknown:
            raise ValueError(f"unknown key column(s): {', '.join(unknown)}")
        report: dict[str, Any] = {"rows": rows, "columns": {}}
        for name in columns:
            q = quote(name)
            miss, distinct, low, high = con.execute(
                f"SELECT count(*) FILTER (WHERE {_missing(name)}), "
                f"count(DISTINCT {q}) FILTER (WHERE NOT {_missing(name)}), "
                f"min({q}) FILTER (WHERE NOT {_missing(name)}), "
                f"max({q}) FILTER (WHERE NOT {_missing(name)}) FROM {view}"
            ).fetchone()
            top = con.execute(
                f"SELECT CAST({q} AS VARCHAR) AS v, count(*) AS n FROM {view} "
                f"WHERE NOT {_missing(name)} GROUP BY 1 ORDER BY n DESC, v LIMIT {int(top_n)}"
            ).fetchall()
            report["columns"][name] = {
                "missing": miss,
                "missing_pct": round(100.0 * miss / rows, 4) if rows else 0.0,
                "distinct": distinct,
                "min": low,
                "max": high,
                "top_values": [[v, n] for v, n in top],
            }
        key = list(key_columns) if key_columns else columns
        key_sql = ", ".join(quote(k) for k in key)
        duplicates = con.execute(
            f"SELECT coalesce(sum(n - 1), 0) FROM "
            f"(SELECT count(*) AS n FROM {view} GROUP BY {key_sql} HAVING count(*) > 1)"
        ).fetchone()[0]
        report["duplicates"] = {"key": key, "extra_rows": int(duplicates)}
        return report
    finally:
        con.close()


def value_counts(path: str | Path, column: str, limit: int = 50) -> list[tuple[str, int]]:
    """Distribution of one column, most common first (e.g. is the pharmacy indicator I/C only?)."""
    con, view = _open(path)
    try:
        columns = [row[0] for row in con.execute(f"DESCRIBE {view}").fetchall()]
        if column not in columns:
            raise ValueError(f"unknown column {column!r}")
        q = quote(column)
        rows = con.execute(
            f"SELECT coalesce(CAST({q} AS VARCHAR), '<NULL>') AS v, count(*) AS n FROM {view} "
            f"GROUP BY 1 ORDER BY n DESC, v LIMIT {int(limit)}"
        ).fetchall()
        return [(v, int(n)) for v, n in rows]
    finally:
        con.close()


def profile_rows(profile: dict[str, Any], source: str, run_id: str) -> list[dict[str, Any]]:
    """Flatten a profile into one row per column (the shape stored in Parquet)."""
    return [
        {
            "run_id": run_id,
            "source": source,
            "column_name": name,
            "row_count": profile["rows"],
            "missing": info["missing"],
            "missing_pct": info["missing_pct"],
            "distinct_values": info["distinct"],
            "min_value": None if info["min"] is None else str(info["min"]),
            "max_value": None if info["max"] is None else str(info["max"]),
            "top_values": json.dumps(info["top_values"], ensure_ascii=False),
        }
        for name, info in profile["columns"].items()
    ]
