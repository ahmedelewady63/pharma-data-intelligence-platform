-- RxNorm concept <-> NDC mapping. Grain: one row per (RXCUI, NDC).
-- rxnorm_key links to dim_rxnorm (-1 when the RXCUI has no concept row).
select
    {{ surrogate_key(['n.rxcui', 'n.ndc']) }} as rxnorm_ndc_key,
    coalesce(r.rxnorm_key, -1) as rxnorm_key,
    n.rxcui,
    n.ndc,
    n.atn,
    n.atv
from {{ ref('stg_rxnorm_ndc') }} n
left join {{ ref('dim_rxnorm') }} r on r.rxcui = n.rxcui and r.rxnorm_key != -1

union all

select -1, -1, null, null, null, null
