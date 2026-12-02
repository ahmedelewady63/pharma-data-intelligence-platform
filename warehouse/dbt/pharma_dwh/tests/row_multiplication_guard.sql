-- A7.4: fact rows per report never exceed the retained source rows.
select r.primaryid, r.n_source, coalesce(f.n_fact, 0) as n_fact
from (
    select primaryid, count(*) as n_source
    from {{ ref('int_faers_drug_retained') }}
    group by 1
) r
join {{ ref('dim_report') }} dr on dr.primaryid = r.primaryid
left join (
    select report_key, count(*) as n_fact
    from {{ ref('fact_report_drug') }}
    group by 1
) f on f.report_key = dr.report_key
where coalesce(f.n_fact, 0) > r.n_source
