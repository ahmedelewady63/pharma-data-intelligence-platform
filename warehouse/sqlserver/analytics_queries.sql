-- Run these queries in SSMS after scripts/load_dwh_sqlserver.py --load.
-- Batch dimensions/facts/marts are copied into schema [dwh]. M5's source tables
-- remain in [dbo].

SELECT TOP (20) *
FROM dwh.mart_top_drugs_by_reports
ORDER BY reports DESC;

SELECT TOP (20) *
FROM dwh.mart_reactions_per_drug
ORDER BY reports DESC;

SELECT *
FROM dwh.mart_match_summary
ORDER BY drugs DESC;

SELECT *
FROM dwh.mart_m5_status_summary
ORDER BY stream, events DESC;

SELECT *
FROM dwh.mart_m5_batch_summary
ORDER BY batch_id;

SELECT TOP (20) *
FROM dwh.mart_nadac_price_latest
ORDER BY nadac_per_unit DESC;

SELECT TOP (20) *
FROM dwh.mart_eg_product_prices
ORDER BY price_egp DESC;

SELECT COUNT_BIG(*) AS retained_reports
FROM dwh.dim_report
WHERE report_key <> -1;

SELECT COUNT_BIG(*) AS drug_records
FROM dwh.fact_report_drug;
