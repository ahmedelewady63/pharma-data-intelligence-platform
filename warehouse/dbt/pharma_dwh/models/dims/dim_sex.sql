-- Static seed (F, M, UNK, NS) + Unknown row.
select
    {{ surrogate_key(['sex']) }} as sex_key,
    sex
from {{ ref('dim_sex_seed') }}

union all

select -1, null
