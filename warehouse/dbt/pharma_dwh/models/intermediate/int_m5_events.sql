{{ config(materialized='table') }}

-- Materialize this M5-to-report join once. Keeping it as a view repeats the join
-- whenever dbt tests inspect it.
-- One row per M5 event_id in `processed`, enriched. Grain: event_id (unique).
-- needs_review is a subset of processed (M5 dual-write), so it is only a FLAG here
-- (left join on event_id, which is unique in both): no row is ever counted twice.
-- Links:
--   rxnorm: matched_rxcui -> dim_rxnorm.rxcui (only when M5 gave an RxCUI)
--   warehouse: primaryid -> dim_report. This is report-level linkage; M5 lacks the
--   route and dose attributes needed to identify one dim_drug row.
select
    p.event_id,
    p.is_raw_event_id,
    p.primaryid,
    p.drug_seq,
    p.original_drug_name,
    p.match_status,
    p.matched_rxcui,
    p.confidence,
    p.evidence_is_json,
    p.quality_status,
    p.processed_at_utc,
    p.batch_id,
    nr.event_id is not null                 as is_needs_review,
    nr.review_reason,
    coalesce(rx.rxnorm_key, -1)             as rxnorm_key,
    rx.str                                  as rxnorm_name,
    rx.tty                                  as rxnorm_tty,
    dr.report_key                           as warehouse_report_key,
    dr.report_key is not null               as in_warehouse,
    r.event_id is not null                  as also_in_rejected
from {{ ref('stg_m5_processed') }} p
left join {{ ref('stg_m5_needs_review') }} nr on nr.event_id = p.event_id
left join {{ ref('stg_m5_rejected') }} r on r.event_id = p.event_id
left join {{ ref('dim_rxnorm') }} rx
    on rx.rxcui = p.matched_rxcui and rx.rxnorm_key != -1
left join {{ ref('dim_report') }} dr
    on p.primaryid is not null
   and dr.report_key = {{ surrogate_key(['p.primaryid']) }}
   and dr.report_key != -1
