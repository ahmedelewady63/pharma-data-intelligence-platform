"""Create a small CSV sample for manually checking matching predictions."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb


def _safe_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def create_review_set(results_dir: Path, output_path: Path) -> None:
    """Write up to 240 deterministic examples across the three output tables."""
    tables = {
        "FAERS": ("match_drug.parquet", "drugname", "prod_ai"),
        "US": ("match_product_us.parquet", "productndc", None),
        "EGYPT": ("match_product_eg.parquet", "commercial_name_en", None),
    }
    limits = {"FAERS": 120, "US": 60, "EGYPT": 60}
    queries = []

    for source, (filename, name_column, ingredient_column) in tables.items():
        path = _safe_path(results_dir / filename)
        ingredient = f'CAST("{ingredient_column}" AS VARCHAR)' if ingredient_column else "''"
        queries.append(
            f"""SELECT '{source}' AS source,
                       CAST("{name_column}" AS VARCHAR) AS input_name,
                       {ingredient} AS input_ingredient,
                       CAST(RXCUI AS VARCHAR) AS predicted_rxcui,
                       match_method,
                       '' AS expected_rxcui
                FROM read_parquet('{path}')
                ORDER BY hash("{name_column}")
                LIMIT {limits[source]}"""
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    query = " UNION ALL ".join(f"({item})" for item in queries)
    connection = duckdb.connect()
    try:
        connection.execute(f"COPY ({query}) TO '{_safe_path(output_path)}' (HEADER, DELIMITER ',')")
    finally:
        connection.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="Prepare examples for human review.")
    parser.add_argument("--results-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("golden_set_review.csv"))
    args = parser.parse_args()
    create_review_set(args.results_dir, args.output)
    print(f"Review sample saved to {args.output}")
    print("Fill expected_rxcui with the verified RxCUI, or NONE when no match exists.")


if __name__ == "__main__":
    main()
