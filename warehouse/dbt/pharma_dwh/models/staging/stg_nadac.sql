-- M3 DataGuard rejected 6 rows with effective_date after as_of_date; they are
-- filtered here the same way. M1 also sends
-- corresponding_generic_drug_effective_date, now carried through.
select
    lpad(regexp_replace(ndc, '[^0-9]', '', 'g'), 11, '0') as ndc,
    ndc_description,
    nadac_per_unit::DOUBLE   as nadac_per_unit,
    pricing_unit,
    effective_date::DATE     as effective_date,
    pharmacy_type_indicator,
    upper(trim(otc))         as otc,
    explanation_code,
    classification_for_rate_setting,
    corresponding_generic_drug_nadac_per_unit::DOUBLE as corresponding_generic_drug_nadac_per_unit,
    corresponding_generic_drug_effective_date::DATE   as corresponding_generic_drug_effective_date,
    as_of_date::DATE         as as_of_date
from {{ source('staging', 'stg_nadac') }}
where as_of_date is null or effective_date <= as_of_date
