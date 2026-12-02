-- M1 real contract (staging_final): primaryid, drug_seq, role_cod, drugname,
-- prod_ai, route, nda_num, dose_amt, dose_unit, dose_form, dose_freq.
-- dechal/rechal/lot_num/dose_vbm are EXCLUDED in the team's attribute mapping
-- (drug_platform_attribute_mapping_nadac.xlsx), so they are no longer carried.
-- nda_num goes to Dim_Drug per that mapping.
--
-- Materialized: the 49.5M-row dedup window runs once, not per consumer.
{{ config(materialized='view') }}
-- DataGuard (M3) rejected 905,574 rows with duplicated (primaryid, drug_seq)
-- keys, first row kept; M1's pack still contains them, so we dedup here the
-- same way (M3 handoff: pending leader decision - tracked as Q2).
with ranked as (
    select
        *,
        row_number() over (
            partition by primaryid, drug_seq
            order by drugname, prod_ai
        ) as rn
    from {{ source('staging', 'stg_faers_drug') }}
)
select
    primaryid::BIGINT        as primaryid,
    drug_seq::INTEGER        as drug_seq,
    upper(trim(role_cod))    as role_cod,
    trim(drugname)           as drugname,
    trim(prod_ai)            as prod_ai,
    trim(route)              as route,
    trim(nda_num)            as nda_num,
    try_cast(dose_amt as DOUBLE) as dose_amt,
    upper(trim(dose_unit))   as dose_unit,
    upper(trim(dose_form))   as dose_form,
    upper(trim(dose_freq))   as dose_freq
from ranked
where rn = 1
