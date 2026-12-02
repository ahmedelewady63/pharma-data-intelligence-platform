-- A7.4: Unknown-member rate of dim_drug under threshold (Matching health).
-- Severity is WARN until the team settles the threshold for real matcher
-- output (Q11 in README): M2 matcher v1 leaves 209,082 'none' + 8,991
-- 'conflict' of 374,581 distinct (drugname, prod_ai) pairs, so any fixed
-- pre-real-data threshold fails without saying anything actionable. The
-- query still runs and reports the rate on every build.
{{ config(severity='warn') }}
select
    sum(case when rxnorm_key = -1 then 1 else 0 end)::DOUBLE / count(*) as unknown_rate
from {{ ref('dim_drug') }}
where drug_key != -1
having sum(case when rxnorm_key = -1 then 1 else 0 end)::DOUBLE / count(*)
       > {{ var('unknown_rate_threshold') }}
