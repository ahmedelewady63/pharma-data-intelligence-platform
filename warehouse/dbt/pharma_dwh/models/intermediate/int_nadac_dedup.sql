-- Rule 7: one row per (NDC, effective_date); when a price repeats across
-- weekly files keep the row with the latest as_of_date.
with ranked as (
    select
        *,
        row_number() over (
            partition by ndc, effective_date
            order by as_of_date desc
        ) as rn
    from {{ ref('stg_nadac') }}
)
select
    ndc,
    ndc_description,
    nadac_per_unit,
    pricing_unit,
    effective_date,
    pharmacy_type_indicator,
    otc,
    explanation_code,
    classification_for_rate_setting,
    corresponding_generic_drug_nadac_per_unit,
    corresponding_generic_drug_effective_date,
    as_of_date
from ranked
where rn = 1
