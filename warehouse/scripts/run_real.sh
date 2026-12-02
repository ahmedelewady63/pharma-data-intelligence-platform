#!/usr/bin/env bash
# Real-data run: M1 staging + real M2 match outputs + real M3 quality tables.
# Never runs the sample generator. Expects:
#   $DIR_DATA/staging/            the 11 stg_*.parquet from M1's staging_final
#   $DIR_DATA/processed/matching/ match_drug / match_product_us / match_product_eg
#   $DIR_DATA/processed/dataguard/quality_summary|quality_metrics (dashboard only)
# Usage: DIR_DATA=/path/to/dataroot bash scripts/run_real.sh
set -euo pipefail
cd "$(dirname "$0")/.."
export DIR_DATA="${DIR_DATA:?Set DIR_DATA to the real data root (holds staging/ and processed/)}"

missing=0
for t in stg_faers_demo stg_faers_drug stg_faers_reac stg_faers_outc \
         stg_ndc_product stg_ndc_package stg_rxnorm_concept stg_rxnorm_ndc \
         stg_rxnorm_relation stg_nadac stg_eg_product; do
  [ -f "$DIR_DATA/staging/$t.parquet" ] || { echo "MISSING: $DIR_DATA/staging/$t.parquet"; missing=1; }
done
for t in match_drug match_product_us match_product_eg; do
  [ -f "$DIR_DATA/processed/matching/$t.parquet" ] || { echo "MISSING: $DIR_DATA/processed/matching/$t.parquet"; missing=1; }
done
[ "$missing" = 0 ] || { echo "Stage the files above, then re-run."; exit 1; }

mkdir -p "$DIR_DATA/warehouse"
dbt build --project-dir dbt/pharma_dwh --profiles-dir dbt/pharma_dwh \
  --vars "staging_subdir: staging"
echo
echo "Warehouse file: $DIR_DATA/warehouse/pharma.duckdb"
echo "Dashboard:      DIR_DATA=$DIR_DATA streamlit run dashboard/app.py"
