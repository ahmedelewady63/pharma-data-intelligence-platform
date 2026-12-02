-- Latest NADAC per product. USD, pharmacy acquisition cost only.
with ranked as (
    select
        f.*,
        row_number() over (partition by f.product_nadac_key order by f.effective_date_key desc) as rn
    from {{ ref('fact_nadac_price') }} f
)
select
    p.ndc,
    p.ndc_description,
    r.nadac_per_unit,
    p.pricing_unit,
    d.full_date as effective_date,
    r.corresponding_generic_drug_nadac_per_unit
from ranked r
join {{ ref('dim_product_nadac') }} p on p.product_nadac_key = r.product_nadac_key
left join {{ ref('dim_date') }} d on d.date_key = r.effective_date_key
where r.rn = 1
order by p.ndc
