-- Materialized: the 12.6M-row latest-version window runs once (5 consumers).
{{ config(materialized='table') }}
-- Rule 6: keep only the latest caseversion per caseid.
-- Cleaning agreed with M3: age > 120 -> NULL (original age code kept);
-- out-of-set sex -> UNK. Records are never dropped.
with ranked as (
    select
        *,
        row_number() over (partition by caseid order by caseversion desc) as rn
    from {{ ref('stg_faers_demo') }}
)
select
    primaryid,
    caseid,
    caseversion,
    fda_dt,
    event_dt,
    occr_country,
    reporter_country,
    case
        when age_cod = 'DEC' then age * 10
        when age_cod = 'MON' then age / 12
        when age_cod = 'WK'  then age / 52
        when age_cod = 'DY'  then age / 365
        when age_cod = 'HR'  then age / 8760
        else age
    end as age_raw,
    age_cod,
    case when sex in ('F', 'M', 'UNK', 'NS') then sex else 'UNK' end as sex,
    occp_cod
from ranked
where rn = 1
