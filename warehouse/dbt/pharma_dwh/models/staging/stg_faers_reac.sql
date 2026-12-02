select
    primaryid::BIGINT  as primaryid,
    trim(pt)           as pt
from {{ source('staging', 'stg_faers_reac') }}
