-- M5 streaming health per micro-batch, from M5's own metrics (as written by M5).
-- Rates are against input_rows. already_seen_rows > 0 means a replay (checkpoint reset
-- or crash recovery), not new data.
select
    batch_id,
    processed_at_utc,
    input_rows,
    duplicate_rows,
    already_seen_rows,
    processed_rows,
    rejected_rows,
    needs_review_rows,
    duration_ms,
    case when input_rows > 0 then rejected_rows::DOUBLE / input_rows end     as rejected_rate,
    case when processed_rows > 0 then needs_review_rows::DOUBLE / processed_rows end as needs_review_rate_of_processed
from {{ ref('stg_m5_metrics') }}
