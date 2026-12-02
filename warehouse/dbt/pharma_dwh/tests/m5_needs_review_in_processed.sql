-- M5 contract: every needs_review event is also in processed. Error if not.
select nr.event_id
from {{ ref('stg_m5_needs_review') }} nr
left join {{ ref('stg_m5_processed') }} p using (event_id)
where p.event_id is null
