-- Real M2 contract (matcher v1): drugname, prod_ai, RXCUI, match_method,
-- match_score; one row per distinct raw (drugname, prod_ai) pair.
--   drugname_norm/prod_ai_norm  derived here as the join keys
--   match_status                derived from match_method with the same rules
--                               M2's engine.py uses in match()/MatchResult
--   confidence                  = match_score
--   evidence                    not exported by the batch outputs (Q7 for M2)
-- match_method='conflict' rows carry RXCUI null; the method value itself is
-- pending the contracts.yaml owner (M2 handoff note, Q8) - kept as-is.
-- 165 normalized (drugname_norm, prod_ai_norm) keys sit on 2+ raw rows (raw
-- spelling variants). The FAERS join uses the normalized keys, so we keep one
-- deterministic row per normalized key: prefer a matched row, then highest
-- score (Q12: M2 should emit unique normalized keys upstream).
with ranked as (
    select
        m.*,
        row_number() over (
            partition by upper(trim(drugname)), upper(trim(coalesce(prod_ai, '')))
            order by (RXCUI is not null) desc, match_score desc, RXCUI
        ) as rn
    from {{ source('matching', 'match_drug') }} m
)
select
    drugname,
    prod_ai,
    upper(trim(drugname))                    as drugname_norm,
    upper(trim(coalesce(prod_ai, '')))       as prod_ai_norm,
    RXCUI                                    as rxcui,
    match_method,
    case
        when match_method = 'conflict' then 'CONFLICT'
        when RXCUI is null then 'UNMATCHED'
        when match_method = 'fuzzy' then 'NEEDS_REVIEW'
        else 'MATCHED'
    end                                      as match_status,
    match_score::DOUBLE                      as confidence,
    cast(null as varchar)                    as evidence
from ranked
where rn = 1
