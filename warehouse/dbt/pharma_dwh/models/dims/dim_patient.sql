-- Grain: one row per distinct (age in years, age_cod). Sex lives on dim_report
-- (per the team's logical schema v3). Age > 120 already nulled upstream.
with profiles as (
    select distinct
        case when age_raw > 120 then null else age_raw end as age,
        age_cod
    from {{ ref('int_faers_demo_latest') }}
)
select
    {{ surrogate_key(['p.age', 'p.age_cod']) }} as patient_key,
    p.age,
    p.age_cod
from profiles p

union all

select -1, null, null
