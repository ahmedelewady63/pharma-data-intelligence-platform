-- M1 real contract: RXCUI, ATN, SAB, ATV. The NDC value sits in ATV with
-- ATN='NDC' as its type. SAB='RXNORM' rows only: the same filter M2's matcher
-- uses, and the MTHSPL half (202,892 rows) carries duplicated (RXCUI, ATV)
-- keys (coverage note Q5). Normalised to 11 digits like stg_nadac.
select
    trim(RXCUI) as rxcui,
    lpad(regexp_replace(ATV, '[^0-9]', '', 'g'), 11, '0') as ndc,
    'NDC' as atn,
    min(trim(ATV)) as atv
from {{ source('staging', 'stg_rxnorm_ndc') }}
where upper(trim(ATN)) = 'NDC' and upper(trim(SAB)) = 'RXNORM'
group by 1, 2
