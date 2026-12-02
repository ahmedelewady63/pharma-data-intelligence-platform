-- A7.4: unique(product_nadac_key, effective_date_key)
select product_nadac_key, effective_date_key, count(*) as n
from {{ ref('fact_nadac_price') }}
group by 1, 2
having count(*) > 1
