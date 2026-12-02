-- Current state of M5 results by match_status. Counted from processed only (a superset
-- of needs_review), with the needs_review share shown as a column, never added on top.
-- rejected is reported as its own line so totals are explicit.
select 'processed' as stream, match_status as status,
       count(*) as events,
       sum(case when is_needs_review then 1 else 0 end) as of_which_needs_review,
       sum(case when in_warehouse then 1 else 0 end)    as linked_to_warehouse,
       sum(case when rxnorm_key != -1 then 1 else 0 end) as linked_to_rxnorm
from {{ ref('int_m5_events') }}
group by match_status
union all
select 'rejected', first_rule_id, count(*), 0, 0, 0
from {{ ref('stg_m5_rejected') }}
group by first_rule_id
