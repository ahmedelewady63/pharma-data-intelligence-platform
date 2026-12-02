-- Egyptian products (community/unofficial source; EGP only, rule 8).
-- Grain: one row per commercial product name.
select
    {{ surrogate_key(['e.commercial_name_en']) }} as product_eg_key,
    e.commercial_name_en,
    e.scientific_name,
    e.drug_class,
    e.route,
    coalesce(mf.manufacturer_key, -1) as manufacturer_key,
    coalesce(rx.rxnorm_key, -1) as rxnorm_key
from {{ ref('stg_eg_product') }} e
left join {{ ref('dim_manufacturer') }} mf on mf.manufacturer = e.manufacturer and mf.manufacturer_key != -1
left join {{ ref('stg_match_product_eg') }} mp on mp.commercial_name_en = e.commercial_name_en
left join {{ ref('dim_rxnorm') }} rx on rx.rxcui = mp.rxcui and rx.rxnorm_key != -1

union all

select -1, null, null, null, null, -1, -1
