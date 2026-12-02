-- Grain: one row per distinct reported drug attribute combination, as in the team's
-- attribute mapping: drugname, prod_ai, route, nda_num, dose_unit, dose_form, dose_freq.
-- dose_amt is a measure and lives in fact_report_drug.
-- Carries the match result and the rxnorm_key of the matched concept.
-- Unmatched rows keep rxnorm_key = -1 (Unknown member, rule 3).
-- Distinct FIRST, then match: the match depends only on (drugname, prod_ai),
-- which is inside the combo key, so joining after the distinct is identical
-- and avoids a 49.5M-row join+aggregate in one pass (OOM on small machines).
with combos as (
    select distinct
        d.drugname, d.prod_ai, d.route, d.nda_num, d.dose_unit, d.dose_form, d.dose_freq
    from {{ ref('stg_faers_drug') }} d
    semi join {{ ref('int_faers_demo_latest') }} r using (primaryid)
),
matched as (
    select
        c.*,
        m.rxcui      as matched_rxcui,
        m.match_method,
        m.match_status,
        m.confidence as match_confidence
    from combos c
    left join {{ ref('stg_match_drug') }} m
        on m.drugname_norm = upper(trim(c.drugname))
       and m.prod_ai_norm  = upper(trim(coalesce(c.prod_ai, '')))
)
select
    {{ surrogate_key(['drugname', 'prod_ai', 'route', 'nda_num', 'dose_unit', 'dose_form', 'dose_freq']) }} as drug_key,
    drugname,
    prod_ai,
    route,
    nda_num,
    dose_unit,
    dose_form,
    dose_freq,
    match_method,
    match_status,
    match_confidence,
    coalesce(rx.rxnorm_key, -1) as rxnorm_key
from matched d
left join {{ ref('dim_rxnorm') }} rx on rx.rxcui = d.matched_rxcui and rx.rxnorm_key != -1

union all

select -1, null, null, null, null, null, null, null,
       null, null, null, -1
