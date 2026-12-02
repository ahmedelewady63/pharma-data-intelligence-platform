"""Verify the marts queried by the dashboard exist before marking refresh done."""

from __future__ import annotations

import os
from pathlib import Path

import duckdb


def main() -> int:
    data_dir = Path(os.environ.get("DIR_DATA", "/opt/pharma/data"))
    database = data_dir / "warehouse" / "pharma.duckdb"
    if not database.is_file() or database.stat().st_size == 0:
        raise SystemExit(f"Warehouse database is missing or empty: {database}")

    required = {
        "mart_top_drugs_by_reports",
        "mart_reactions_per_drug",
        "mart_match_summary",
        "mart_nadac_price_latest",
        "mart_eg_product_prices",
    }
    with duckdb.connect(str(database), read_only=True) as connection:
        available = {
            row[0]
            for row in connection.execute(
                "SELECT table_name FROM information_schema.tables "
                "WHERE table_schema = 'main'"
            ).fetchall()
        }

    missing = sorted(required - available)
    if missing:
        raise SystemExit(f"Dashboard marts are missing: {', '.join(missing)}")
    print(f"Dashboard ready: verified {len(required)} marts in {database}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
