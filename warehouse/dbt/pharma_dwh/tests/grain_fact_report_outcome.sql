-- A7.4: one row per report + outcome code
select report_key, outcome_key, count(*) as n
from {{ ref('fact_report_outcome') }}
group by 1, 2
having count(*) > 1
