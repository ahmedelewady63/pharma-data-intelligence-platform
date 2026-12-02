"""Post-match checks on files (PDF M3 task member3/post-match, quality report inputs).

Definitions come from contracts/contracts.yaml, not from this module:
  * match_drug.RXCUI is nullable and "NULL = Unknown" (contracts.yaml, match_drug)
  * match_drug.match_method is one of exact, brand_to_ingredient, fuzzy, none
  * the dim_drug Unknown member has rxnorm_key = -1 ("Unknown = -1", dim_drug)
The share of rows with an RXCUI is the match rate; the share with key -1 is the Unknown rate.
Nothing here sets a threshold. The numbers are written to quality_observations so quarters can
be compared. M2 and M6 still have to agree these definitions so dbt tests do not repeat them.
dim_drug does not exist until M6 builds it: that check only runs when a file is supplied.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from dataguard.duckdb_validate import CSV_NULL, _duckdb, _lit, _q
from dataguard.parquet_out import write_observations


def _reader(path: str | Path) -> str:
    p = str(path)
    if p.lower().endswith((".parquet", ".pq")):
        return f"read_parquet({_lit(p)})"
    return f"read_csv({_lit(p)}, header = true, all_varchar = true, nullstr = {_lit(CSV_NULL)})"


def _rate(num: int, den: int) -> float | None:
    return round(num / den, 4) if den else None


def post_match_rows(
    match_drug: str | Path | None = None, dim_drug: str | Path | None = None
) -> list[dict[str, Any]]:
    """Return observation rows (metric, numerator, denominator, value, note)."""
    if match_drug is None and dim_drug is None:
        raise ValueError("give a match_drug file and/or a dim_drug file")
    duckdb = _duckdb()
    con = duckdb.connect()
    rows: list[dict[str, Any]] = []
    try:
        if match_drug is not None:
            con.execute(f"CREATE VIEW m AS SELECT * FROM {_reader(match_drug)}")
            cols = {r[0] for r in con.execute("DESCRIBE m").fetchall()}
            for need in ("RXCUI", "match_method"):
                if need not in cols:
                    raise ValueError(f"match_drug file has no column {need}")
            total = con.execute("SELECT count(*) FROM m").fetchone()[0]
            matched = con.execute(
                f"SELECT count(*) FROM m WHERE {_q('RXCUI')} IS NOT NULL "
                f"AND trim(CAST({_q('RXCUI')} AS VARCHAR)) <> ''"
            ).fetchone()[0]
            rows.append(
                {
                    "metric": "match_drug.match_rate",
                    "numerator": matched,
                    "denominator": total,
                    "value": _rate(matched, total),
                    "note": "rows with an RXCUI / all rows (NULL RXCUI = Unknown)",
                }
            )
            for method, count in con.execute(
                "SELECT CAST(match_method AS VARCHAR), count(*) FROM m GROUP BY 1 ORDER BY 1"
            ).fetchall():
                rows.append(
                    {
                        "metric": f"match_drug.method.{method}",
                        "numerator": count,
                        "denominator": total,
                        "value": _rate(count, total),
                        "note": "share of rows with this match_method",
                    }
                )
        if dim_drug is not None:
            con.execute(f"CREATE VIEW d AS SELECT * FROM {_reader(dim_drug)}")
            cols = {r[0] for r in con.execute("DESCRIBE d").fetchall()}
            if "rxnorm_key" not in cols:
                raise ValueError("dim_drug file has no column rxnorm_key")
            total = con.execute("SELECT count(*) FROM d").fetchone()[0]
            unknown = con.execute(
                "SELECT count(*) FROM d WHERE try_cast(rxnorm_key AS BIGINT) = -1"
            ).fetchone()[0]
            rows.append(
                {
                    "metric": "dim_drug.unknown_rate",
                    "numerator": unknown,
                    "denominator": total,
                    "value": _rate(unknown, total),
                    "note": "dim_drug rows with rxnorm_key -1 (Unknown) / all rows",
                }
            )
    finally:
        con.close()
    return rows


def write_post_match(
    run_id: str,
    out_dir: str | Path | None,
    match_drug: str | Path | None = None,
    dim_drug: str | Path | None = None,
    source: str = "post_match",
) -> tuple[list[dict[str, Any]], Path]:
    rows = post_match_rows(match_drug, dim_drug)
    return rows, write_observations(rows, out_dir, run_id, source)
