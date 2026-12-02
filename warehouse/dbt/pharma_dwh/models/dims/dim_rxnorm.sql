-- Standard concept hub. Grain: one row per RxNorm concept (RXCUI).
-- M1's stg_rxnorm_concept lists many rows per RXCUI (TTY/STR synonyms), so we
-- pick one canonical row per RXCUI: TTY priority IN > PIN > MIN > BN > SCD >
-- SBD > other, then the alphabetically first STR (M6 integration decision,
-- noted in the README; synonym rows are preserved in stg_rxnorm_concept).
with ranked as (
    select
        *,
        row_number() over (
            partition by rxcui
            order by
                case tty
                    when 'IN'  then 0
                    when 'PIN' then 1
                    when 'MIN' then 2
                    when 'BN'  then 3
                    when 'SCD' then 4
                    when 'SBD' then 5
                    else 6
                end,
                str
        ) as rn
    from {{ ref('stg_rxnorm_concept') }}
)
select
    {{ surrogate_key(['rxcui']) }} as rxnorm_key,
    rxcui,
    str,
    tty,
    sab,
    suppress
from ranked
where rn = 1

union all

select -1, null, null, null, null, null
