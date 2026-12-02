-- A7.4: one row per report + reaction source row
select report_key, reaction_key, count(*) as n
from {{ ref('fact_report_reaction') }}
group by 1, 2
having count(*) > 1
