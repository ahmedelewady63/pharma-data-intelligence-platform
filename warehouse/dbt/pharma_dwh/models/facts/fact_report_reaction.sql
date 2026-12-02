-- Grain: one row per report + reaction concept (factless bridge).
select distinct
    {{ surrogate_key(['r.primaryid']) }} as report_key,
    coalesce(dr.reaction_key, -1) as reaction_key
from {{ ref('int_faers_reac_retained') }} r
left join {{ ref('dim_reaction') }} dr on dr.pt = r.pt and dr.reaction_key != -1
