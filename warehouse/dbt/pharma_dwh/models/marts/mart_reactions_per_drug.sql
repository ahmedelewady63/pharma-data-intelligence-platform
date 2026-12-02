-- Reactions per drug, joined through dim_report (never DRUG x REAC directly).
select
    upper(coalesce(rx.str, d.drugname, 'Unknown')) as drug,
    r.pt                                    as reaction,
    count(distinct fr.report_key)           as reports
from {{ ref('fact_report_reaction') }} fr
join {{ ref('dim_reaction') }} r on r.reaction_key = fr.reaction_key
join {{ ref('fact_report_drug') }} fd on fd.report_key = fr.report_key and fd.role_cod = 'PS'
join {{ ref('dim_drug') }} d on d.drug_key = fd.drug_key
left join {{ ref('dim_rxnorm') }} rx on rx.rxnorm_key = d.rxnorm_key and rx.tty = 'IN'
group by 1, 2
order by reports desc, drug, reaction
