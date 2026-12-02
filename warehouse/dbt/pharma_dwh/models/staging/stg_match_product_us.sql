-- Real M2 contract: productndc, RXCUI, match_method, match_score; unique per
-- productndc (verified). match_status derived as in stg_match_drug (methods
-- here: ndc_code, substance, none).
select
    productndc,
    RXCUI                         as rxcui,
    match_method,
    case
        when match_method = 'conflict' then 'CONFLICT'
        when RXCUI is null then 'UNMATCHED'
        when match_method = 'fuzzy' then 'NEEDS_REVIEW'
        else 'MATCHED'
    end                           as match_status,
    match_score::DOUBLE           as confidence,
    cast(null as varchar)         as evidence
from {{ source('matching', 'match_product_us') }}
