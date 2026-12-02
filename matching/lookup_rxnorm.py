"""Search the local RxNorm staging table by part of its preferred term."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb


def main() -> None:
    parser = argparse.ArgumentParser(description="Find RxCUIs in local RxNorm staging.")
    parser.add_argument("term", help="A word or phrase to search in RxNorm STR")
    parser.add_argument(
        "--staging",
        type=Path,
        default=Path("data/staging/stg_rxnorm_concept.parquet"),
        help="Path to stg_rxnorm_concept.parquet",
    )
    parser.add_argument("--limit", type=int, default=50)
    args = parser.parse_args()

    path = args.staging.resolve().as_posix().replace("'", "''")
    connection = duckdb.connect()
    try:
        rows = connection.execute(
            f"""SELECT RXCUI, TTY, STR
                FROM read_parquet('{path}')
                WHERE upper(trim(SAB))='RXNORM'
                  AND upper(trim(SUPPRESS))='N'
                  AND upper(STR) LIKE ?
                ORDER BY CASE TTY
                    WHEN 'SCD' THEN 1 WHEN 'SBD' THEN 2
                    WHEN 'IN' THEN 3 WHEN 'PIN' THEN 4
                    WHEN 'MIN' THEN 5 WHEN 'BN' THEN 6 ELSE 9 END,
                    STR, RXCUI
                LIMIT ?""",
            [f"%{args.term.upper()}%", args.limit],
        ).fetchall()
    finally:
        connection.close()

    if not rows:
        print("No exact text hit in the local RxNorm staging table.")
        print("Try a shorter ingredient word. No hit does not prove expected_rxcui=NONE.")
        return

    print(f"{'RXCUI':<12} {'TTY':<6} STR")
    for rxcui, tty, text in rows:
        print(f"{rxcui:<12} {tty:<6} {text}")


if __name__ == "__main__":
    main()
