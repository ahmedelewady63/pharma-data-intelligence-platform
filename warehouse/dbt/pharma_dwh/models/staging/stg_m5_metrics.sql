-- M5 `metrics`: one row per micro-batch (batch_id). batch_id restarts at 0 if M5's
-- checkpoint is deleted and old rows are then overwritten, so it is not a durable run id.
select
    batch_id::BIGINT          as batch_id,
    input_rows::BIGINT as input_rows,
    duplicate_rows::BIGINT as duplicate_rows,
    already_seen_rows::BIGINT as already_seen_rows,
    processed_rows::BIGINT as processed_rows,
    rejected_rows::BIGINT as rejected_rows,
    needs_review_rows::BIGINT as needs_review_rows,
    duration_ms::BIGINT as duration_ms,
    try_cast(processed_at as TIMESTAMPTZ) at time zone 'UTC' as processed_at_utc
from {{ source('m5', 'm5_metrics') }}
