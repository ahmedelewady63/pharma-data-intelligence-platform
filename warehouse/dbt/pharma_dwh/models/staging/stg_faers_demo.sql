-- occp_cod (reporter occupation) goes to Dim_Report per the team's attribute mapping.
select
    primaryid::BIGINT                    as primaryid,
    caseid::BIGINT                       as caseid,
    caseversion::INTEGER                 as caseversion,
    fda_dt::DATE                         as fda_dt,
    event_dt::DATE                       as event_dt,
    upper(trim(occr_country))            as occr_country,
    upper(trim(reporter_country))        as reporter_country,
    age::DOUBLE                          as age,
    upper(trim(age_cod))                 as age_cod,
    upper(trim(sex))                     as sex,
    upper(trim(occp_cod))                as occp_cod
from {{ source('staging', 'stg_faers_demo') }}
