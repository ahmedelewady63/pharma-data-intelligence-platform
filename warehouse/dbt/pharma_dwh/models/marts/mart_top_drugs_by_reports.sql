-- Most-reported drugs. Reports counted with COUNT(DISTINCT report_key),
-- never COUNT(*) across facts (rule 2).
select
    upper(coalesce(rx.str, d.drugname, 'Unknown')) as drug,
    count(distinct f.report_key)          as reports,
    count(*)                              as drug_records
from {{ ref('fact_report_drug') }} f
left join {{ ref('dim_drug') }} d on d.drug_key = f.drug_key
left join {{ ref('dim_rxnorm') }} rx on rx.rxnorm_key = d.rxnorm_key and rx.tty = 'IN'
group by 1
order by reports desc, drug_records desc
