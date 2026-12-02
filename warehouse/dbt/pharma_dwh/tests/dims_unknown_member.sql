-- Rule 3: every dimension carries its Unknown member with key -1.
{% set checks = [
    ('dim_date', 'date_key'),
    ('dim_sex', 'sex_key'),
    ('dim_country', 'country_key'),
    ('dim_patient', 'patient_key'),
    ('dim_report', 'report_key'),
    ('dim_reaction', 'reaction_key'),
    ('dim_outcome', 'outcome_key'),
    ('dim_drug', 'drug_key'),
    ('dim_rxnorm', 'rxnorm_key'),
    ('dim_rxnorm_ndc', 'rxnorm_ndc_key'),
    ('dim_rxnorm_relation', 'rxnorm_relation_key'),
    ('dim_manufacturer', 'manufacturer_key'),
    ('dim_product_us', 'product_us_key'),
    ('dim_package_us', 'package_us_key'),
    ('dim_product_nadac', 'product_nadac_key'),
    ('dim_product_eg', 'product_eg_key'),
] %}
{% for model, key in checks %}
select '{{ model }}' as dim
from {{ ref(model) }}
where {{ key }} = -1
group by 1
having count(*) != 1
{{ "union all" if not loop.last }}
{% endfor %}
