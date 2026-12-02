-- M5 `needs_review`: a SUBSET of processed (dual-write by design). review_reason is
-- 'guard', 'match' or 'guard,match'. Used only to flag processed events, never unioned.
select
    event_id,
    trim(original_drug_name)                                as original_drug_name,
    review_reason,
    coalesce(review_reason like '%guard%', false)           as reason_guard,
    coalesce(review_reason like '%match%', false)           as reason_match,
    upper(trim(match_status))                               as match_status,
    upper(trim(quality_status))                             as quality_status,
    try_cast(processed_at as TIMESTAMPTZ) at time zone 'UTC' as processed_at_utc,
    batch_id::BIGINT                                        as batch_id
from {{ source('m5', 'm5_needs_review') }}
