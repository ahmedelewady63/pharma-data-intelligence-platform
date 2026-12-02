-- FDA NDC package level. Grain: one row per package code.
with ranked_packages as (
    select *,
        row_number() over (
            partition by ndcpackagecode
            order by product_id, productndc, packagedescription
        ) as rn
    from {{ ref('stg_ndc_package') }}
    where nullif(trim(ndcpackagecode), '') is not null
)
select
    {{ surrogate_key(['pk.ndcpackagecode']) }} as package_us_key,
    pk.product_id,
    pk.productndc,
    pk.ndcpackagecode,
    pk.packagedescription,
    coalesce(pu.product_us_key, -1) as product_us_key
from ranked_packages pk
left join {{ ref('dim_product_us') }} pu on pu.product_id = pk.product_id and pu.product_us_key != -1
where pk.rn = 1

union all

select -1, null, null, null, null, -1
