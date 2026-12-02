-- One row per guard issue of a rejected event (M3 Issue: rule_id, field, message, severity).
-- Rejected rows whose issues text is not valid JSON produce no rows here (see
-- stg_m5_rejected.issues_is_json).
select
    r.event_id,
    r.batch_id,
    json_extract_string(j.issue, '$.rule_id')  as rule_id,
    json_extract_string(j.issue, '$.field')    as field,
    json_extract_string(j.issue, '$.message')  as message,
    json_extract_string(j.issue, '$.severity') as severity
from {{ ref('stg_m5_rejected') }} r
cross join lateral (
    select unnest(from_json(try_cast(r.issues as JSON), '["JSON"]')) as issue
) j
where r.issues_is_json
