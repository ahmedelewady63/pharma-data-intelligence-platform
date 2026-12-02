-- Materialized: the retention semi join runs once.
{{ config(materialized='table') }}
select o.*
from {{ ref('stg_faers_outc') }} o
semi join {{ ref('int_faers_demo_latest') }} d using (primaryid)
