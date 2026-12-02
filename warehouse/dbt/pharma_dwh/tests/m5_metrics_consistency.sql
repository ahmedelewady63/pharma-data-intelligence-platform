-- M5 batch counts must add up as M5 writes them: processed + rejected + duplicates
-- cannot exceed input_rows. WARN: replays reset batch_id and can overwrite rows.
{{ config(severity='warn') }}
select batch_id, input_rows, processed_rows, rejected_rows, duplicate_rows
from {{ ref('stg_m5_metrics') }}
where processed_rows + rejected_rows + duplicate_rows > input_rows
