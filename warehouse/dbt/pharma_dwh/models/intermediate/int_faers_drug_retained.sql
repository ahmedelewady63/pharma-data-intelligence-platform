{{ config(materialized='view') }}
-- Keep the large FAERS drug source lazy. Matching attributes are represented
-- in dim_drug; the drug fact consumes the source attributes and retained IDs.
select d.*
from {{ ref('stg_faers_drug') }} d
semi join {{ ref('int_faers_demo_latest') }} r using (primaryid)
