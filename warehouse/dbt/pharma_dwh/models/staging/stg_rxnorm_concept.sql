-- M1 real contract: uppercase RxNorm columns (RXCUI, SAB, TTY, STR, SUPPRESS).
-- One RXCUI appears on many rows (different TTY/STR synonyms); dim_rxnorm
-- picks the canonical row per RXCUI.
select distinct
    trim(RXCUI)             as rxcui,
    trim(STR)               as str,
    upper(trim(TTY))        as tty,
    upper(trim(SAB))        as sab,
    upper(trim(SUPPRESS))   as suppress
from {{ source('staging', 'stg_rxnorm_concept') }}
