-- Grain (documented, A7.1): one row per FAERS report + drug record
-- (primaryid + drug_seq). Never joined flat with REAC or OUTC (rule 1).
select
    {{ surrogate_key(['d.primaryid']) }} as report_key,
    coalesce(dd.drug_key, -1) as drug_key,
    d.drug_seq,
    d.role_cod,
    d.dose_amt
from {{ ref('int_faers_drug_retained') }} d
left join {{ ref('dim_drug') }} dd
    on dd.drug_key = {{ surrogate_key(['d.drugname', 'd.prod_ai', 'd.route', 'd.nda_num', 'd.dose_unit', 'd.dose_form', 'd.dose_freq']) }}
