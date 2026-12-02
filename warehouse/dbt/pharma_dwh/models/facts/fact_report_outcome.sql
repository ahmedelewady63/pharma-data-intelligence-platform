-- Grain: one row per report + outcome code (factless).
select distinct
    {{ surrogate_key(['o.primaryid']) }} as report_key,
    coalesce(oc.outcome_key, -1) as outcome_key
from {{ ref('int_faers_outc_retained') }} o
left join {{ ref('dim_outcome') }} oc on oc.outc_cod = o.outc_cod and oc.outcome_key != -1
