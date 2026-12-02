-- M5 `processed`: one row per event_id (M5 upserts on event_id, so unique by design).
-- Contract (M5 sinks.py): event_id, original_drug_name, match_status, matched_drug_id,
-- confidence_score, matching_evidence (JSON text), quality_status, processed_at (UTC ISO-8601
-- text, one value per micro-batch), batch_id.
-- matched_drug_id is the RxCUI text for a real-matcher MATCHED row (M2 engine.py:
-- None if conflict else rxcui); NULL for CONFLICT and UNMATCHED.
-- needs_review rows are ALSO written here (M5 dual-write, intentional): this table is the
-- superset of events; never add stg_m5_needs_review to it.
-- primaryid/drug_seq come from event_id = '<primaryid>-<drug_seq>'; ids without that shape
-- (for example 'raw-<hash>' for events M5 could not key) get NULLs and is_raw_event_id.
select
    event_id,
    event_id like 'raw-%'                                  as is_raw_event_id,
    case when regexp_matches(event_id, '^[0-9]+-[0-9]+$')
         then split_part(event_id, '-', 1)::BIGINT end      as primaryid,
    case when regexp_matches(event_id, '^[0-9]+-[0-9]+$')
         then split_part(event_id, '-', 2)::INTEGER end     as drug_seq,
    trim(original_drug_name)                                as original_drug_name,
    upper(trim(match_status))                               as match_status,
    nullif(trim(matched_drug_id), '')                       as matched_rxcui,
    confidence_score::DOUBLE                                as confidence,
    matching_evidence,
    coalesce(try_cast(matching_evidence as JSON) is not null, false) as evidence_is_json,
    -- Evidence = M2 dataclass list [{rule, detail, score}] (common/interfaces.py).
    json_array_length(try_cast(matching_evidence as JSON))                as evidence_count,
    json_extract_string(try_cast(matching_evidence as JSON), '$[0].rule') as evidence_first_rule,
    try_cast(json_extract_string(try_cast(matching_evidence as JSON), '$[0].detail') as varchar) as evidence_first_detail,
    try_cast(json_extract_string(try_cast(matching_evidence as JSON), '$[0].score') as double)   as evidence_first_score,
    upper(trim(quality_status))                             as quality_status,
    try_cast(processed_at as TIMESTAMPTZ) at time zone 'UTC' as processed_at_utc,
    batch_id::BIGINT                                        as batch_id
from {{ source('m5', 'm5_processed') }}
