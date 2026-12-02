-- FDA NDC product level (kept distinct from package level, rule 5).
-- Grain: one row per NDC product_id. Pick one deterministic row per product
-- and one preferred matching result so source duplicates cannot multiply it.
with products as (
    select *
    from {{ ref('stg_ndc_product') }}
    where nullif(trim(product_id), '') is not null
    qualify row_number() over (
        partition by product_id
        order by productndc, proprietaryname, nonproprietaryname, labelername
    ) = 1
), matches as (
    select productndc, rxcui
    from {{ ref('stg_match_product_us') }}
    qualify row_number() over (
        partition by productndc
        order by
            case match_status
                when 'MATCHED' then 0
                when 'NEEDS_REVIEW' then 1
                when 'CONFLICT' then 2
                else 3
            end,
            confidence desc nulls last,
            rxcui nulls last
    ) = 1
)
select
    {{ surrogate_key(['p.product_id']) }} as product_us_key,
    p.product_id,
    p.productndc,
    p.producttypename,
    p.proprietaryname,
    p.nonproprietaryname,
    p.dosageformname,
    p.routename,
    p.start_marketing_date,
    p.labelername,
    p.marketingcategoryname,
    p.applicationnumber,
    p.substancename,
    p.active_numerator_strength,
    p.active_ingred_unit,
    p.pharm_classes,
    coalesce(mf.manufacturer_key, -1) as manufacturer_key,
    coalesce(rx.rxnorm_key, -1) as rxnorm_key
from products p
left join {{ ref('dim_manufacturer') }} mf on mf.manufacturer = p.labelername and mf.manufacturer_key != -1
left join matches mp on mp.productndc = p.productndc
left join {{ ref('dim_rxnorm') }} rx on rx.rxcui = mp.rxcui and rx.rxnorm_key != -1

union all

select -1, null, null, null, null, null, null, null, null, null, null, null,
       null, null, null, null, -1, -1
