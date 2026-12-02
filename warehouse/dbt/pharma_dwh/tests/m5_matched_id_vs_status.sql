-- Assumption from M2's engine.py: matched_drug_id (RxCUI) is NULL exactly for
-- CONFLICT / UNMATCHED. WARN, not error: verify on real M5 output before hardening.
{{ config(severity='warn') }}
select event_id, match_status, matched_rxcui
from {{ ref('stg_m5_processed') }}
where (match_status = 'MATCHED' and matched_rxcui is null)
   or (match_status in ('CONFLICT', 'UNMATCHED') and matched_rxcui is not null)
