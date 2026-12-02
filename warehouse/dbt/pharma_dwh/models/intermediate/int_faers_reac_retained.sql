-- Materialized: the retention semi join runs once.
{{ config(materialized='table') }}
select r.*
from {{ ref('stg_faers_reac') }} r
semi join {{ ref('int_faers_demo_latest') }} d using (primaryid)
