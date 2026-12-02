-- M1 real contract: RXCUI1, REL, RXCUI2, RELA, SAB. SAB is constant RXNORM in
-- the M1 pack and the (rxcui_1, rxcui_2, rel, rela) grain is already unique
-- without it (verified); it is kept as an attribute (schema v3).
select
    trim(RXCUI1)         as rxcui_1,
    trim(RXCUI2)         as rxcui_2,
    upper(trim(REL))     as rel,
    trim(RELA)           as rela,
    upper(trim(SAB))     as sab
from {{ source('staging', 'stg_rxnorm_relation') }}
