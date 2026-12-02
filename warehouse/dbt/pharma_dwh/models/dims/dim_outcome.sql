-- Grain: one row per distinct outcome code (FAERS OUTC).
select
    {{ surrogate_key(['outc_cod']) }} as outcome_key,
    outc_cod
from (select distinct outc_cod from {{ ref('int_faers_outc_retained') }} where outc_cod is not null)

union all

select -1, null
