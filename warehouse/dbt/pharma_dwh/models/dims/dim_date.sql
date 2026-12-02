-- Role-playing calendar (event / fda / effective / effective_generic roles
-- are chosen at query time). Grain: one row per calendar day, plus Unknown.
-- Spine covers the real data: fda_dt 1986-2026, NADAC 2025-2026. 1,763 FAERS
-- rows carry corrupt event_dt values (year 1 to 5023); they fall outside the
-- spine on purpose and land on the Unknown date member (Q9 for M1/M3).
with spine as (
    select d::DATE as full_date
    from generate_series(DATE '1985-01-01', DATE '2027-12-31', interval 1 day) t(d)
)
select
    (year(full_date) * 10000 + month(full_date) * 100 + day(full_date)) as date_key,
    full_date,
    year(full_date)  as year,
    month(full_date) as month,
    day(full_date)   as day,
    dayofweek(full_date) as day_of_week,
    quarter(full_date)   as quarter
from spine

union all

select -1, null, null, null, null, null, null
