-- Egyptian prices in EGP (unofficial community data). Never placed on the
-- same axis as USD NADAC prices (rule 8).
select
    p.commercial_name_en,
    p.scientific_name,
    m.manufacturer,
    f.price_egp
from {{ ref('fact_eg_price') }} f
join {{ ref('dim_product_eg') }} p on p.product_eg_key = f.product_eg_key
left join {{ ref('dim_manufacturer') }} m on m.manufacturer_key = p.manufacturer_key
order by f.price_egp desc
