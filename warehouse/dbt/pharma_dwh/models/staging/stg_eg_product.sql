-- The M1 pack has 5 commercial names on 2 rows each (4 identical pairs;
-- SEPTOLA differs in manufacturer). dim_product_eg's grain is one row per
-- name, so we keep one deterministic row per name (Q6: ask M1/M5 which
-- SEPTOLA row is canonical).
with ranked as (
    select
        *,
        row_number() over (
            partition by trim(commercial_name_en)
            order by scientific_name, manufacturer
        ) as rn
    from {{ source('staging', 'stg_eg_product') }}
)
select
    trim(commercial_name_en)  as commercial_name_en,
    trim(scientific_name)     as scientific_name,
    trim(drug_class)          as drug_class,
    trim(route)               as route,
    trim(manufacturer)        as manufacturer,
    price_egp::DOUBLE         as price_egp
from ranked
where rn = 1
