-- Grain: one row per Egyptian product (initial; becomes product + price date
-- if price history exists later). EGP only: never compare with USD (rule 8).
select
    {{ surrogate_key(['e.commercial_name_en']) }} as price_key,
    coalesce(pe.product_eg_key, -1) as product_eg_key,
    e.price_egp
from {{ ref('stg_eg_product') }} e
left join {{ ref('dim_product_eg') }} pe on pe.commercial_name_en = e.commercial_name_en and pe.product_eg_key != -1
