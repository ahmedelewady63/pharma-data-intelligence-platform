-- Role-playing (reporter / occurrence). Grain: one row per country code.
with codes as (
    select occr_country as country_code from {{ ref('int_faers_demo_latest') }}
    union
    select reporter_country from {{ ref('int_faers_demo_latest') }}
)
select
    {{ surrogate_key(['country_code']) }} as country_key,
    country_code
from codes
where country_code is not null

union all

select -1, null
