-- Why M5 events were rejected, by DataGuard rule (all issues, not only the first).
select rule_id, field, severity, count(*) as issue_count, count(distinct event_id) as events
from {{ ref('stg_m5_rejected_issues') }}
group by rule_id, field, severity
