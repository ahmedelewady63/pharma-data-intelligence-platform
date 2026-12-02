"""Create a small CSV sample for manually checking matching predictions."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb


def _safe_path(path: Path) -> str:
    return path.resolve().as_posix().replace("'", "''")


def create_review_set(results_dir: Path, staging_dir: Path, output_path: Path) -> None:
    """Write 240 review examples and include their source ingredient fields."""
    faers_path = _safe_path(results_dir / "match_drug.parquet")
    us_match_path = _safe_path(results_dir / "match_product_us.parquet")
    egypt_match_path = _safe_path(results_dir / "match_product_eg.parquet")
    us_source_path = _safe_path(staging_dir / "stg_ndc_product.parquet")
    egypt_source_path = _safe_path(staging_dir / "stg_eg_product.parquet")

    queries = [
        f"""SELECT 'FAERS' AS source,
                   CAST(drugname AS VARCHAR) AS input_name,
                   CAST(prod_ai AS VARCHAR) AS input_ingredient,
                   CAST(RXCUI AS VARCHAR) AS predicted_rxcui,
                   match_method,
                   '' AS expected_rxcui
            FROM read_parquet('{faers_path}')
            ORDER BY hash(drugname, prod_ai)
            LIMIT 120""",
        f"""WITH joined AS (
                SELECT m.productndc, m.RXCUI, m.match_method,
                       p.substancename,
                       ROW_NUMBER() OVER (
                           PARTITION BY m.productndc
                           ORDER BY p.substancename NULLS LAST
                       ) AS row_number
                FROM read_parquet('{us_match_path}') AS m
                LEFT JOIN read_parquet('{us_source_path}') AS p
                  ON regexp_replace(m.productndc, '[^0-9]', '', 'g') =
                     regexp_replace(p.productndc, '[^0-9]', '', 'g')
            )
            SELECT 'US' AS source,
                   CAST(productndc AS VARCHAR) AS input_name,
                   CAST(substancename AS VARCHAR) AS input_ingredient,
                   CAST(RXCUI AS VARCHAR) AS predicted_rxcui,
                   match_method,
                   '' AS expected_rxcui
            FROM joined
            WHERE row_number = 1
            ORDER BY hash(productndc)
            LIMIT 60""",
        f"""WITH joined AS (
                SELECT m.commercial_name_en, m.RXCUI, m.match_method,
                       e.scientific_name,
                       ROW_NUMBER() OVER (
                           PARTITION BY m.commercial_name_en
                           ORDER BY e.scientific_name NULLS LAST
                       ) AS row_number
                FROM read_parquet('{egypt_match_path}') AS m
                LEFT JOIN read_parquet('{egypt_source_path}') AS e
                  ON upper(trim(m.commercial_name_en)) = upper(trim(e.commercial_name_en))
            )
            SELECT 'EGYPT' AS source,
                   CAST(commercial_name_en AS VARCHAR) AS input_name,
                   CAST(scientific_name AS VARCHAR) AS input_ingredient,
                   CAST(RXCUI AS VARCHAR) AS predicted_rxcui,
                   match_method,
                   '' AS expected_rxcui
            FROM joined
            WHERE row_number = 1
            ORDER BY hash(commercial_name_en)
            LIMIT 60""",
    ]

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
    parser.add_argument("--staging-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, default=Path("golden_set_review.csv"))
    args = parser.parse_args()
    create_review_set(args.results_dir, args.staging_dir, args.output)
    print(f"Review sample saved to {args.output}")
    print("Fill expected_rxcui with the verified RxCUI, or NONE when no match exists.")


if __name__ == "__main__":
    main()
