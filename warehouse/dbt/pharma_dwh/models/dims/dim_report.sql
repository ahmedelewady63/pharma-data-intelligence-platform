-- The hub of the FAERS star. Grain: one row per retained report version.
-- Patient resolution lives in int_report_patient (step 1); here only the
-- small country/date role lookups remain.
select
    {{ surrogate_key(['d.primaryid']) }} as report_key,
    d.primaryid,
    d.caseid,
    d.caseversion,
    d.occp_cod,
    d.fda_dt,
    d.patient_key,
    d.sex_key,
    coalesce(rc.country_key, -1) as reporter_country_key,
    coalesce(oc.country_key, -1) as occr_country_key,
    coalesce(ed.date_key, -1) as event_date_key,
    coalesce(fd.date_key, -1) as fda_date_key
from {{ ref('int_report_patient') }} d
left join {{ ref('dim_country') }} rc on rc.country_code = d.reporter_country
left join {{ ref('dim_country') }} oc on oc.country_code = d.occr_country
left join {{ ref('dim_date') }} ed on ed.full_date = d.event_dt
left join {{ ref('dim_date') }} fd on fd.full_date = d.fda_dt

union all

-- Unknown member (rule 3)
select -1, null, null, null, null, null, -1, -1, -1, -1, -1, -1
