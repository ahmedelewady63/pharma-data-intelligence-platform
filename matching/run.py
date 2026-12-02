"""Command-line runner for Member 2's batch matching outputs."""

from __future__ import annotations

import argparse
import logging
from pathlib import Path

from common.settings import layer_dir
from matching.pipeline import run_matching


def main() -> None:
    parser = argparse.ArgumentParser(description="Build drug matching tables from staging Parquet.")
    parser.add_argument(
        "--staging-dir",
        type=Path,
        default=layer_dir("staging"),
        help="Folder containing Member 1 stg_*.parquet outputs.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=layer_dir("processed"),
        help="Folder for match_*.parquet outputs and matching_profile.json.",
    )
    parser.add_argument(
        "--fuzzy",
        action="store_true",
        help="Enable fuzzy matching for all input tables; this can take substantially longer.",
    )
    parser.add_argument(
        "--fuzzy-egypt",
        action="store_true",
        help="Enable fuzzy matching for Egyptian products without enabling it across FAERS.",
    )
    parser.add_argument(
        "--dataguard-dir",
        type=Path,
        default=None,
        help="DataGuard output root; when supplied, REJECTED staging rows are excluded.",
    )
    parser.add_argument(
        "--dataguard-run-id",
        default=None,
        help="Airflow/DataGuard run id used to select this run's rejected rows.",
    )
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    outputs = run_matching(
        args.staging_dir,
        args.output_dir,
        enable_fuzzy=args.fuzzy,
        fuzzy_egypt=args.fuzzy_egypt,
        dataguard_dir=args.dataguard_dir,
        dataguard_run_id=args.dataguard_run_id,
    )
    for name, path in outputs.items():
        logging.getLogger("matching.run").info("%s: %s", name, path)


if __name__ == "__main__":
    main()
