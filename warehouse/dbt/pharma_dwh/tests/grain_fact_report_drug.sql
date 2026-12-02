-- A7.4: unique(report_key, drug_seq)
select report_key, drug_seq, count(*) as n
from {{ ref('fact_report_drug') }}
group by 1, 2
having count(*) > 1
