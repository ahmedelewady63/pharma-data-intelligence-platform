-- Relations between concepts (e.g. brand -> ingredient).
-- Grain: one row per (rxcui_1, rxcui_2, rel, rela). rxnorm_key_1/_2 link to dim_rxnorm.
select
    {{ surrogate_key(['r.rxcui_1', 'r.rxcui_2', 'r.rel', 'r.rela']) }} as rxnorm_relation_key,
    coalesce(a.rxnorm_key, -1) as rxnorm_key_1,
    coalesce(b.rxnorm_key, -1) as rxnorm_key_2,
    r.rxcui_1,
    r.rxcui_2,
    r.rel,
    r.rela,
    r.sab
from {{ ref('stg_rxnorm_relation') }} r
left join {{ ref('dim_rxnorm') }} a on a.rxcui = r.rxcui_1 and a.rxnorm_key != -1
left join {{ ref('dim_rxnorm') }} b on b.rxcui = r.rxcui_2 and b.rxnorm_key != -1

union all

select -1, -1, -1, null, null, null, null, null
