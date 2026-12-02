-- dim_report, step 1: resolve the patient member per retained report.
-- Split out of dim_report so the 12.6M-row window + patient join does not
-- share one query with the country/date lookups (memory on small machines).
{{ config(materialized='table') }}
with sex_map as (
    select sex, sex_key from {{ ref('dim_sex') }} where sex_key != -1
),
demo as (
    select
        d.*,
        coalesce(sm.sex_key, -1) as sex_key,
        case when d.age_raw > 120 then null else d.age_raw end as age_clean
    from {{ ref('int_faers_demo_latest') }} d
    left join sex_map sm on sm.sex = d.sex
)
select
    d.primaryid,
    d.caseid,
    d.caseversion,
    d.fda_dt,
    d.event_dt,
    d.occr_country,
    d.reporter_country,
    d.occp_cod,
    coalesce(p.patient_key, -1) as patient_key,
    d.sex_key
from demo d
left join {{ ref('dim_patient') }} p
    on p.age is not distinct from d.age_clean
    and p.age_cod is not distinct from d.age_cod
    and p.patient_key != -1
