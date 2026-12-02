-- productndc stands in for product_id (same as stg_ndc_product, Q3).
-- The M1 pack holds 4 exactly-duplicated package rows; distinct removes them.
select distinct
    productndc          as product_id,
    productndc          as productndc,
    ndcpackagecode      as ndcpackagecode,
    packagedescription  as packagedescription
from {{ source('staging', 'stg_ndc_package') }}
