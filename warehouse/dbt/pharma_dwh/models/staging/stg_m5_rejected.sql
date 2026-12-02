-- M5 `rejected`: events DataGuard rejected, or malformed lines kept as raw text.
-- issues = JSON list of M3 Issue objects: {rule_id, field, message, severity} (common/interfaces.py,
-- severity is 'error' or 'warning'). One row per issue lives in stg_m5_rejected_issues.
-- An event can in theory exist here and in processed if it was replayed with different
-- content; marts report both counts and do not delete either.
select
    event_id,
    event_id like 'raw-%'                                   as is_raw_event_id,
    trim(drugname)                                          as drugname,
    upper(trim(quality_status))                             as quality_status,
    issues,
    try_cast(issues as JSON) is not null                    as issues_is_json,
    json_array_length(try_cast(issues as JSON))             as issue_count,
    coalesce(
        json_extract_string(try_cast(issues as JSON), '$[0].rule_id'),
        'unknown')                                          as first_rule_id,
    json_extract_string(try_cast(issues as JSON), '$[0].message') as first_message,
    json_extract_string(try_cast(issues as JSON), '$[0].field')   as first_field,
    raw_record,
    try_cast(processed_at as TIMESTAMPTZ) at time zone 'UTC' as processed_at_utc,
    batch_id::BIGINT                                        as batch_id
from {{ source('m5', 'm5_rejected') }}
