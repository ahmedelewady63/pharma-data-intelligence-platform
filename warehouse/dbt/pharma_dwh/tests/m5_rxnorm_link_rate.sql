-- Matched events (MATCHED with an RxCUI) whose RxCUI is missing from dim_rxnorm.
-- WARN: means M5's RxNorm source differs from M1's staging.
{{ config(severity='warn') }}
select event_id, matched_rxcui
from {{ ref('int_m5_events') }}
where matched_rxcui is not null and rxnorm_key = -1
