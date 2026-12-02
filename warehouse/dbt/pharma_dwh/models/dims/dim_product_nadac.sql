-- NADAC products. Grain: one row per 11-digit NDC (text, zero-padded).
-- int_nadac_dedup is per (NDC, effective_date), so one NDC can carry several
-- descriptions/units across weekly files, and one NDC can map to several
-- RXCUIs in dim_rxnorm_ndc; both would duplicate the key (13 real cases).
-- Keep the latest-as_of row per NDC and the lowest rxnorm_ndc_key per NDC.
with per_ndc as (
    select
        n.*,
        row_number() over (
            partition by n.ndc
            order by n.as_of_date desc, n.ndc_description
        ) as rn
    from {{ ref('int_nadac_dedup') }} n
),
mapped as (
    select ndc, min(rxnorm_ndc_key) as rxnorm_ndc_key
    from {{ ref('dim_rxnorm_ndc') }}
    where rxnorm_ndc_key != -1
    group by ndc
)
select
    {{ surrogate_key(['p.ndc']) }} as product_nadac_key,
    p.ndc,
    p.ndc_description,
    p.pricing_unit,
    p.otc,
    coalesce(m.rxnorm_ndc_key, -1) as rxnorm_ndc_key
from per_ndc p
left join mapped m on m.ndc = p.ndc
where p.rn = 1

union all

select -1, null, null, null, null, -1
