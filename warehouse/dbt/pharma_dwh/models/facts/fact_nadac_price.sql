-- Grain: one row per NDC product + effective date (after dedup, rule 7).
-- Prices are USD pharmacy acquisition cost, never retail or patient price.
select
    coalesce(pn.product_nadac_key, -1) as product_nadac_key,
    coalesce(d.date_key, -1) as effective_date_key,
    coalesce(dg.date_key, -1) as generic_effective_date_key,
    n.nadac_per_unit,
    n.corresponding_generic_drug_nadac_per_unit,
    n.pharmacy_type_indicator,
    n.explanation_code,
    n.classification_for_rate_setting
from {{ ref('int_nadac_dedup') }} n
left join {{ ref('dim_product_nadac') }} pn on pn.ndc = n.ndc and pn.product_nadac_key != -1
left join {{ ref('dim_date') }} d on d.full_date = n.effective_date
left join {{ ref('dim_date') }} dg on dg.full_date = n.corresponding_generic_drug_effective_date
