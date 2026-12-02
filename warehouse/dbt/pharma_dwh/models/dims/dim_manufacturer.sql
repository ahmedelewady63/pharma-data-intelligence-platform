-- Labelers (NDC products) and Egyptian manufacturers share one dim.
-- Grain: one row per distinct name. labelername is set when the name is an
-- NDC labeler, NULL for Egyptian-only manufacturers.
with lab as (
    select distinct labelername from {{ ref('stg_ndc_product') }} where labelername is not null
),
names as (
    select labelername as manufacturer from lab
    union
    select manufacturer from {{ ref('stg_eg_product') }} where manufacturer is not null
)
select
    {{ surrogate_key(['n.manufacturer']) }} as manufacturer_key,
    l.labelername,
    n.manufacturer
from names n
left join lab l on l.labelername = n.manufacturer

union all

select -1, null, null
