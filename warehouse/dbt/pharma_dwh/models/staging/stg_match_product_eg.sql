-- Real M2 contract: commercial_name_en, RXCUI, match_method, match_score
-- (methods: ingredient, ingredient_set, fuzzy, none). The source EG catalog
-- has 5 names on two rows, so this table has 5 duplicated names; keep the
-- best-scoring row per name to protect dim_product_eg's grain (Q6).
with ranked as (
    select
        *,
        row_number() over (
            partition by commercial_name_en
            order by match_score desc nulls last, RXCUI
        ) as rn
    from {{ source('matching', 'match_product_eg') }}
)
select
    commercial_name_en,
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
from ranked
where rn = 1
