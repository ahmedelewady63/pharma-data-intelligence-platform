-- Matching health: status mix, mean confidence and the Unknown-member rate.
select
    coalesce(match_status, 'UNMATCHED')            as match_status,
    count(*)                                       as drugs,
    round(avg(match_confidence), 3)                as avg_confidence,
    round(100.0 * sum(case when rxnorm_key = -1 then 1 else 0 end) / count(*), 2) as unknown_pct
from {{ ref('dim_drug') }}
where drug_key != -1
group by 1
order by drugs desc
