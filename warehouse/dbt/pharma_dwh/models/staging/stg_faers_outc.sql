select
    primaryid::BIGINT      as primaryid,
    upper(trim(outc_cod))  as outc_cod
from {{ source('staging', 'stg_faers_outc') }}
