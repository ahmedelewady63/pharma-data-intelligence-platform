#!/usr/bin/env bash
# End-to-end run on the SAMPLE pack only: data -> dbt build (models + tests).
# This script always uses the pack-local ./data directory, never an external
# DIR_DATA, so it cannot touch a real dev data pack. For a real-data run see
# README, "Switching to real data" (dbt is invoked directly, no generator).
set -euo pipefail
cd "$(dirname "$0")/.."
export DIR_DATA="$PWD/data"

mkdir -p "$DIR_DATA/warehouse"
python scripts/generate_sample_data.py
# M5 streaming sources: empty typed files so dbt always finds them (real rows come from
# scripts/extract_m5.py). Existing files are never overwritten.
python scripts/extract_m5.py --empty-if-missing
dbt build --project-dir dbt/pharma_dwh --profiles-dir dbt/pharma_dwh
echo
echo "Warehouse file: $DIR_DATA/warehouse/pharma.duckdb"
echo "Dashboard:      pip install -r requirements-dashboard.txt && streamlit run dashboard/app.py"
