-- M1 real contract: no product_id, producttypename or start_marketing_date.
-- productndc is unique in the M1 pack (verified), so it stands in for
-- product_id (team contract question Q3). producttypename and
-- start_marketing_date stay NULL to keep dim_product_us's shape (Q4).
-- M1 adds marketingcategoryname, applicationnumber, substancename; they pass
-- through for downstream use (M2's matcher reads substancename).
select
    productndc                          as product_id,
    productndc                          as productndc,
    cast(null as varchar)               as producttypename,
    proprietaryname                     as proprietaryname,
    nonproprietaryname                  as nonproprietaryname,
    dosageformname                      as dosageformname,
    routename                           as routename,
    cast(null as date)                  as start_marketing_date,
    labelername                         as labelername,
    marketingcategoryname               as marketingcategoryname,
    applicationnumber                   as applicationnumber,
    substancename                       as substancename,
    active_numerator_strength           as active_numerator_strength,
    active_ingred_unit                  as active_ingred_unit,
    pharm_classes                       as pharm_classes
from {{ source('staging', 'stg_ndc_product') }}
