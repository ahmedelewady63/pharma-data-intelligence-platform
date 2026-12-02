-- Member 6 analytics queries (branch member6/analytics).
-- Run against the warehouse DuckDB file, e.g.:
--   duckdb data/warehouse/pharma.duckdb -readonly < analytics/analytics_queries.sql
-- Rules honored: COUNT(DISTINCT report_key) for reports, no flat DRUG x REAC
-- x OUTC joins, EGP never compared with USD.

-- 1) Most reported drugs -----------------------------------------------------
select
    coalesce(rx.str, d.drugname, 'Unknown') as drug,
    count(distinct f.report_key)            as reports
from fact_report_drug f
left join dim_drug d   on d.drug_key = f.drug_key
left join dim_rxnorm rx on rx.rxnorm_key = d.rxnorm_key and rx.tty = 'IN'
group by 1
order by reports desc;

-- 2) Reactions per drug (primary suspect only) -------------------------------
select
    coalesce(rx.str, d.drugname, 'Unknown') as drug,
    r.pt                                    as reaction,
    count(distinct fr.report_key)           as reports
from fact_report_reaction fr
join dim_reaction r       on r.reaction_key = fr.reaction_key
join fact_report_drug fd  on fd.report_key = fr.report_key and fd.role_cod = 'PS'
join dim_drug d           on d.drug_key = fd.drug_key
left join dim_rxnorm rx   on rx.rxnorm_key = d.rxnorm_key and rx.tty = 'IN'
group by 1, 2
order by reports desc, drug, reaction;

-- 3) Match rate and Unknown-member rate --------------------------------------
select
    coalesce(match_status, 'UNMATCHED') as match_status,
    count(*)                            as drugs,
    round(avg(match_confidence), 3)     as avg_confidence,
    round(100.0 * sum(case when rxnorm_key = -1 then 1 else 0 end) / count(*), 2) as unknown_pct
from dim_drug
where drug_key != -1
group by 1
order by drugs desc;

-- 4) M3-style group-by without row explosion: outcomes per report ------------
-- Safe because it aggregates per fact, never joins DRUG x OUTC flat.
select
    o.outc_cod,
    count(distinct f.report_key) as reports
from fact_report_outcome f
join dim_outcome o on o.outcome_key = f.outcome_key
group by 1
order by 2 desc;

-- 5) NADAC price per drug (USD, acquisition cost only) -----------------------
select
    p.ndc,
    p.ndc_description,
    f.nadac_per_unit,
    p.pricing_unit,
    d.full_date as effective_date
from fact_nadac_price f
join dim_product_nadac p on p.product_nadac_key = f.product_nadac_key
left join dim_date d     on d.date_key = f.effective_date_key
order by p.ndc, d.full_date;

-- 6) Egypt prices (EGP, unofficial, never on a USD axis) ---------------------
select
    p.commercial_name_en,
    p.scientific_name,
    m.manufacturer,
    f.price_egp
from fact_eg_price f
join dim_product_eg p    on p.product_eg_key = f.product_eg_key
left join dim_manufacturer m on m.manufacturer_key = p.manufacturer_key
order by f.price_egp desc;

-- 7) Reconciliation: retained reports equal distinct report_keys -------------
select
    (select count(*) from dim_report where report_key != -1) as retained_reports,
    (select count(distinct report_key) from fact_report_drug) as reports_in_drug_fact,
    (select count(distinct report_key) from fact_report_reaction) as reports_in_reac_fact,
    (select count(distinct report_key) from fact_report_outcome) as reports_in_outc_fact;
