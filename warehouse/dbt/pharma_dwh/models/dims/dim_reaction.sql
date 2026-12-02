-- Grain: one row per distinct reaction preferred term (FAERS REAC).
select
    {{ surrogate_key(['pt']) }} as reaction_key,
    pt
from (select distinct pt from {{ ref('int_faers_reac_retained') }} where pt is not null)

union all

select -1, null
